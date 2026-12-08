// SPDX-License-Identifier: MPL-2.0

use std::collections::VecDeque;
use std::sync::LazyLock;
use std::time::Duration;

use cosmic::cosmic_config::{self, CosmicConfigEntry};
use cosmic::iced::platform_specific::shell::wayland::commands::popup::{destroy_popup, get_popup};
use cosmic::iced::{futures, stream, window::Id, Limits, Subscription};
use cosmic::prelude::*;
use cosmic::theme::Text as TextStyle;
use cosmic::widget;
use futures::SinkExt;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

/// Status derived from recent samples, for coloring the panel text.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Status {
    /// No samples received yet.
    NoData,
    /// Only losses in the recent window.
    Loss,
    /// The median of recent round-trip times, in milliseconds.
    Value(f64),
}

use crate::config::Config;
use crate::fl;

/// How long to wait before restarting a dead `ping` process.
const PING_RESTART_DELAY: Duration = Duration::from_secs(3);
/// Number of samples kept for display smoothing.
const SAMPLE_WINDOW: usize = 16;

/// Unique identifier in RDNN (reverse domain name notation) format.
const APP_RDNN: &str = "io.github.apnea.cosmic-ext-ping";

/// Widget id used to autosize the applet window to its contents.
static AUTOSIZE_ID: LazyLock<cosmic::widget::Id> =
    LazyLock::new(|| cosmic::widget::Id::new("ping-main"));

/// Parameters for the background `ping` sampler.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct PingParams {
    host: String,
    interval: u64,
}

/// A single observation from the `ping` process.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Sample {
    /// A successful reply with its round-trip time in milliseconds.
    Rtt(f64),
    /// A timeout, unreachable host, or dead `ping` process.
    Loss,
}

/// The application model stores app-specific state used to describe its interface and
/// drive its logic.
pub struct AppModel {
    /// Application state which is managed by the COSMIC runtime.
    core: cosmic::Core,
    /// The popup id.
    popup: Option<Id>,
    /// Configuration data that persists between application runs.
    config: Config,
    /// Recent observations, oldest first.
    samples: VecDeque<Sample>,
    /// Pending popup input fields.
    host_input: String,
    warn_input: String,
    crit_input: String,
}

/// Messages emitted by the application and its widgets.
#[derive(Debug, Clone)]
pub enum Message {
    TogglePopup,
    PopupClosed(Id),
    Sample(Sample),
    UpdateConfig(Config),
    SetHost(String),
    HostSubmitted,
    SetWarn(String),
    WarnSubmitted,
    SetCrit(String),
    CritSubmitted,
}

/// Extract the round-trip time in milliseconds from a `ping` output line.
fn parse_rtt(line: &str) -> Option<f64> {
    let start = line.find("time=")? + "time=".len();
    let rest = &line[start..];
    let end = rest.find(" ms")?;
    rest[..end].trim().parse().ok()
}

/// Decide whether a `ping` output line indicates a lost packet or unreachable host.
fn is_loss(line: &str) -> bool {
    line.contains("no answer yet")
        || line.contains("Request timeout")
        || line.contains("Unreachable")
        || line.contains("100% packet loss")
}

/// Extract the panel summary from recent samples.
///
/// The value is the median of the most recent round-trip times so that a single
/// dropped or delayed reply does not flicker the panel.
fn display_status(samples: &VecDeque<Sample>) -> (String, Status) {
    if samples.is_empty() {
        return (String::from("\u{2026}"), Status::NoData);
    }

    let mut recent = samples.iter().rev().take(SAMPLE_WINDOW);
    let mut rtts: Vec<f64> = recent
        .clone()
        .filter_map(|sample| match sample {
            Sample::Rtt(rtt) => Some(*rtt),
            Sample::Loss => None,
        })
        .collect();

    if rtts.is_empty() {
        return (String::from("\u{2014}"), Status::Loss);
    }

    let loss = recent.any(|sample| matches!(sample, Sample::Loss));
    let status = if loss {
        Status::Loss
    } else {
        rtts.sort_unstable_by(f64::total_cmp);
        Status::Value(rtts[rtts.len() / 2])
    };

    let median = rtts[rtts.len() / 2];
    let label = if median < 10.0 {
        format!("{median:.1} ms")
    } else {
        format!("{median:.0} ms")
    };

    (label, status)
}

/// Run `ping` in the background, emitting a message per observation.
///
/// The stream never ends: if `ping` exits (bad host, DNS failure, missing binary,
/// etc.), it is restarted after a delay. The subscription is dropped — killing the
/// `ping` process — whenever the host or interval changes.
fn ping_stream(params: PingParams) -> impl futures::Stream<Item = Message> + 'static {
    let PingParams { host, interval } = params;

    stream::channel(8, move |mut output: futures::channel::mpsc::Sender<Message>| async move {
        loop {
            let mut child = match Command::new("ping")
                .arg("-O")
                .arg("-i")
                .arg(interval.to_string())
                .arg(&host)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .kill_on_drop(true)
                .spawn()
            {
                Ok(child) => child,
                Err(why) => {
                    eprintln!("failed to spawn ping: {why}");
                    _ = output.send(Message::Sample(Sample::Loss)).await;
                    tokio::time::sleep(PING_RESTART_DELAY).await;
                    continue;
                }
            };

            let Some(stdout) = child.stdout.take() else {
                _ = output.send(Message::Sample(Sample::Loss)).await;
                tokio::time::sleep(PING_RESTART_DELAY).await;
                continue;
            };

            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Some(rtt) = parse_rtt(&line) {
                    _ = output.send(Message::Sample(Sample::Rtt(rtt))).await;
                } else if is_loss(&line) {
                    _ = output.send(Message::Sample(Sample::Loss)).await;
                }
            }

            // `ping` exited: bad host, DNS failure, missing binary, etc.
            _ = output.send(Message::Sample(Sample::Loss)).await;
            tokio::time::sleep(PING_RESTART_DELAY).await;
        }
    })
}

/// Create a COSMIC application from the app model
impl cosmic::Application for AppModel {
    /// The async executor that will be used to run your application's commands.
    type Executor = cosmic::executor::Default;

    /// Data that your application receives to its init method.
    type Flags = ();

    /// Messages which the application and its widgets will emit.
    type Message = Message;

    /// Unique identifier in RDNN (reverse domain name notation) format.
    const APP_ID: &'static str = APP_RDNN;

    fn core(&self) -> &cosmic::Core {
        &self.core
    }

    fn core_mut(&mut self) -> &mut cosmic::Core {
        &mut self.core
    }

    /// Initializes the application with any given flags and startup commands.
    fn init(
        core: cosmic::Core,
        _flags: Self::Flags,
    ) -> (Self, Task<cosmic::Action<Self::Message>>) {
        // Construct the app model with the runtime's core.
        let config = cosmic_config::Config::new(Self::APP_ID, Config::VERSION)
            .map_or_else(
                |_| Config::default(),
                |context| match Config::get_entry(&context) {
                    Ok(config) => config,
                    Err((_errors, config)) => {
                        eprintln!("error loading app config: {config:?}");
                        config
                    }
                },
            );

        let host_input = config.host.clone();
        let warn_input = config.warn_ms.to_string();
        let crit_input = config.crit_ms.to_string();

        let app = AppModel {
            core,
            popup: None,
            config,
            samples: VecDeque::new(),
            host_input,
            warn_input,
            crit_input,
        };

        (app, Task::none())
    }

    fn on_close_requested(&self, id: Id) -> Option<Message> {
        Some(Message::PopupClosed(id))
    }

    /// Describes the interface based on the current state of the application model.
    ///
    /// The applet's button in the panel will be drawn using the main view method.
    /// This view should emit messages to toggle the applet's popup window, which will
    /// be drawn using the `view_window` method.
    fn view(&self) -> Element<'_, Self::Message> {
        let (label, status) = display_status(&self.samples);

        let cosmic_theme = self.core.system_theme().cosmic();
        let color = match status {
            Status::NoData => cosmic::iced::Color::from_rgb(0.5, 0.5, 0.5),
            Status::Loss => cosmic_theme.destructive_color().into(),
            Status::Value(rtt) => {
                if rtt >= self.config.crit_ms {
                    cosmic_theme.destructive_color().into()
                } else if rtt >= self.config.warn_ms {
                    cosmic_theme.warning_color().into()
                } else {
                    cosmic_theme.success_color().into()
                }
            }
        };

        let text = self
            .core
            .applet
            .text(label)
            .font(cosmic::font::mono())
            .class(TextStyle::Color(color));

        // Autosize so the applet window hugs the text instead of wrapping it.
        cosmic::widget::autosize::autosize(
            self.core
                .applet
                .text_button(text, Message::TogglePopup),
            AUTOSIZE_ID.clone(),
        )
        .into()
    }

    /// The applet's popup window will be drawn using this view method. If there are
    /// multiple poups, you may match the id parameter to determine which popup to
    /// create a view for.
    fn view_window(&self, _id: Id) -> Element<'_, Self::Message> {
        let content_list = widget::list_column()
            .add(widget::settings::item(
                fl!("host"),
                widget::text_input("", &self.host_input)
                    .on_input(Message::SetHost)
                    .on_submit(|_| Message::HostSubmitted),
            ))
            .add(widget::settings::item(
                fl!("warn-threshold"),
                widget::text_input("", &self.warn_input)
                    .on_input(Message::SetWarn)
                    .on_submit(|_| Message::WarnSubmitted),
            ))
            .add(widget::settings::item(
                fl!("crit-threshold"),
                widget::text_input("", &self.crit_input)
                    .on_input(Message::SetCrit)
                    .on_submit(|_| Message::CritSubmitted),
            ));

        self.core.applet.popup_container(content_list).into()
    }

    /// Register subscriptions for this application.
    ///
    /// Subscriptions are long-lived async tasks running in the background which
    /// emit messages to the application through a channel. They may be conditionally
    /// activated by selectively appending to the subscription batch, and will
    /// continue to execute for the duration that they remain in the batch.
    fn subscription(&self) -> Subscription<Self::Message> {
        let params = PingParams {
            host: self.config.host.clone(),
            interval: self.config.interval_secs,
        };

        // Restart the sampler whenever the host or interval changes.
        let ping_subscription = Subscription::run_with(params, |params: &PingParams| {
            ping_stream(params.clone())
        });

        Subscription::batch(vec![
            ping_subscription,
            // Watch for application configuration changes.
            self.core()
                .watch_config::<Config>(Self::APP_ID)
                .map(|update| Message::UpdateConfig(update.config)),
        ])
    }

    /// Handles messages emitted by the application and its widgets.
    ///
    /// Tasks may be returned for asynchronous execution of code in the background
    /// on the application's async runtime. The application will not exit until all
    /// tasks are finished.
    fn update(&mut self, message: Self::Message) -> Task<cosmic::Action<Self::Message>> {
        match message {
            Message::Sample(sample) => {
                if self.samples.len() >= SAMPLE_WINDOW {
                    self.samples.pop_front();
                }
                self.samples.push_back(sample);
            }
            Message::UpdateConfig(config) => {
                self.config = config;
            }
            Message::SetHost(host) => {
                self.host_input = host;
            }
            Message::HostSubmitted => {
                let host = self.host_input.trim().to_string();
                if !host.is_empty() && host != self.config.host {
                    self.save_config(|config| config.host = host);
                }
            }
            Message::SetWarn(warn) => {
                self.warn_input = warn;
            }
            Message::WarnSubmitted => {
                if let Ok(warn_ms) = self.warn_input.trim().parse::<f64>() {
                    if (warn_ms - self.config.warn_ms).abs() > f64::EPSILON {
                        self.save_config(|config| config.warn_ms = warn_ms);
                    }
                } else {
                    self.warn_input = self.config.warn_ms.to_string();
                }
            }
            Message::SetCrit(crit) => {
                self.crit_input = crit;
            }
            Message::CritSubmitted => {
                if let Ok(crit_ms) = self.crit_input.trim().parse::<f64>() {
                    if (crit_ms - self.config.crit_ms).abs() > f64::EPSILON {
                        self.save_config(|config| config.crit_ms = crit_ms);
                    }
                } else {
                    self.crit_input = self.config.crit_ms.to_string();
                }
            }
            Message::TogglePopup => {
                return if let Some(p) = self.popup.take() {
                    destroy_popup(p)
                } else {
                    let new_id = Id::unique();
                    self.popup.replace(new_id);
                    let mut popup_settings = self.core.applet.get_popup_settings(
                        self.core.main_window_id().unwrap(),
                        new_id,
                        None,
                        None,
                        None,
                    );
                    popup_settings.positioner.size_limits = Limits::NONE
                        .max_width(372.0)
                        .min_width(300.0)
                        .min_height(200.0)
                        .max_height(1080.0);
                    get_popup(popup_settings)
                }
            }
            Message::PopupClosed(id) => {
                if self.popup.as_ref() == Some(&id) {
                    self.popup = None;
                }
            }
        }
        Task::none()
    }

    fn style(&self) -> Option<cosmic::iced::theme::Style> {
        Some(cosmic::applet::style())
    }
}

impl AppModel {
    /// Apply a change to the configuration and persist it.
    ///
    /// The config watcher will deliver the new values back to the app as an
    /// `UpdateConfig` message.
    fn save_config(&self, apply: impl FnOnce(&mut Config)) {
        let mut config = self.config.clone();
        apply(&mut config);

        let context = match cosmic_config::Config::new(APP_RDNN, Config::VERSION) {
            Ok(context) => context,
            Err(why) => {
                eprintln!("unable to create config context: {why}");
                return;
            }
        };

        if let Err(why) = config.write_entry(&context) {
            eprintln!("unable to save config: {why}");
        }
    }
}
