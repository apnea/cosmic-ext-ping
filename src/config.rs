// SPDX-License-Identifier: MPL-2.0

// The derived `PartialEq` compares `f64` config values directly; that is fine for
// detecting config changes.
#![allow(clippy::float_cmp)]

use cosmic::cosmic_config::{self, cosmic_config_derive::CosmicConfigEntry, CosmicConfigEntry};

#[derive(Debug, Clone, CosmicConfigEntry, PartialEq)]
#[version = 1]
pub struct Config {
    pub host: String,
    /// Seconds between ICMP requests, as passed to `ping -i`.
    pub interval_secs: u64,
    /// Panel text turns yellow at or above this round-trip time in milliseconds.
    pub warn_ms: f64,
    /// Panel text turns red at or above this round-trip time in milliseconds.
    pub crit_ms: f64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: String::from("google.com"),
            interval_secs: 1,
            warn_ms: 50.0,
            crit_ms: 150.0,
        }
    }
}
