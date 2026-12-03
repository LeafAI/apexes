//! The user's UI preferences, kept in `~/.apexes/ui.json`.
//!
//! App-owned theme and local operator-monitoring preferences live here. The
//! window's size and position are persisted by `eframe`, which also clamps a
//! saved position to the monitors that are connected *now*, so a window is
//! never restored off-screen after a monitor is unplugged.

use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::{operator_monitoring::MonitoringThresholds, theme::ThemeChoice};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiPreferences {
    #[serde(default)]
    pub theme: ThemeChoice,
    #[serde(default)]
    monitoring: MonitoringPreferences,
    #[serde(default)]
    acknowledged_alerts: BTreeSet<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct MonitoringPreferences {
    heartbeat_secs: u16,
    snapshot_secs: u16,
}

impl Default for MonitoringPreferences {
    fn default() -> Self {
        Self {
            heartbeat_secs: 5,
            snapshot_secs: 5,
        }
    }
}

impl UiPreferences {
    /// `~/.apexes/ui.json`, next to the files the supervisor keeps.
    pub fn default_path(home: &Path) -> PathBuf {
        home.join(".apexes").join("ui.json")
    }

    /// Loads preferences; a missing or unreadable file means the defaults. A
    /// corrupt file must never stop the app from starting.
    pub fn load(path: &Path) -> Self {
        let mut preferences: Self = std::fs::read_to_string(path)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default();
        if MonitoringThresholds::new(
            preferences.monitoring.heartbeat_secs,
            preferences.monitoring.snapshot_secs,
        )
        .is_none()
        {
            preferences.monitoring = MonitoringPreferences::default();
        }
        preferences
            .acknowledged_alerts
            .retain(|id| !id.trim().is_empty() && id.len() <= 512);
        if preferences.acknowledged_alerts.len() > 512 {
            preferences.acknowledged_alerts.clear();
        }
        preferences
    }

    pub fn monitoring_thresholds(&self) -> MonitoringThresholds {
        MonitoringThresholds::new(
            self.monitoring.heartbeat_secs,
            self.monitoring.snapshot_secs,
        )
        .unwrap_or_default()
    }

    pub fn set_monitoring_thresholds(&mut self, thresholds: MonitoringThresholds) {
        self.monitoring = MonitoringPreferences {
            heartbeat_secs: thresholds.heartbeat_secs(),
            snapshot_secs: thresholds.snapshot_secs(),
        };
    }

    pub fn acknowledged_alerts(&self) -> &BTreeSet<String> {
        &self.acknowledged_alerts
    }

    pub fn set_acknowledged_alerts(&mut self, alerts: BTreeSet<String>) {
        let mut alerts: BTreeSet<_> = alerts
            .into_iter()
            .filter(|id| !id.trim().is_empty() && id.len() <= 512)
            .collect();
        if alerts.len() > 512 {
            alerts.clear();
        }
        self.acknowledged_alerts = alerts;
    }

    /// Saves preferences. Written to a temporary file and renamed, so a crash
    /// mid-write cannot leave a half-written file behind.
    pub fn save(&self, path: &Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let text = serde_json::to_string_pretty(self).map_err(std::io::Error::other)?;
        let temp = path.with_extension("json.tmp");
        std::fs::write(&temp, text)?;
        std::fs::rename(&temp, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir()
            .join(format!(
                "apexes-prefs-{name}-{}",
                uuid::Uuid::new_v4().simple()
            ))
            .join("ui.json")
    }

    fn cleanup(path: &Path) {
        if let Some(dir) = path.parent() {
            std::fs::remove_dir_all(dir).ok();
        }
    }

    #[test]
    fn the_default_is_to_follow_the_system() {
        assert_eq!(UiPreferences::default().theme, ThemeChoice::System);
        assert_eq!(
            UiPreferences::default().monitoring_thresholds(),
            MonitoringThresholds::default()
        );
    }

    #[test]
    fn preferences_round_trip_and_survive_a_restart() {
        let path = temp_path("roundtrip");
        for theme in ThemeChoice::ALL {
            let mut preferences = UiPreferences {
                theme,
                ..UiPreferences::default()
            };
            let thresholds = MonitoringThresholds::new(37, 19).unwrap();
            preferences.set_monitoring_thresholds(thresholds);
            let acknowledgements = BTreeSet::from([
                "session-a:heartbeat:stale".to_string(),
                "session-a:limit:daily-loss".to_string(),
            ]);
            preferences.set_acknowledged_alerts(acknowledgements.clone());
            preferences.save(&path).unwrap();
            let loaded = UiPreferences::load(&path);
            assert_eq!(loaded.theme, theme);
            assert_eq!(loaded.monitoring_thresholds(), thresholds);
            assert_eq!(loaded.acknowledged_alerts(), &acknowledgements);
        }
        cleanup(&path);
    }

    #[test]
    fn a_missing_or_corrupt_file_means_defaults_and_never_an_error() {
        let path = temp_path("corrupt");
        assert_eq!(UiPreferences::load(&path), UiPreferences::default());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        for bad in [
            "",
            "not json",
            r#"{"theme":"purple"}"#,
            "[1,2,3]",
            r#"{"theme":7}"#,
        ] {
            std::fs::write(&path, bad).unwrap();
            assert_eq!(
                UiPreferences::load(&path),
                UiPreferences::default(),
                "{bad:?}"
            );
        }
        cleanup(&path);
    }

    #[test]
    fn invalid_monitoring_thresholds_fall_back_without_losing_the_theme() {
        let path = temp_path("invalid-monitoring");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            r#"{"theme":"dark","monitoring":{"heartbeat_secs":2,"snapshot_secs":999}}"#,
        )
        .unwrap();
        let loaded = UiPreferences::load(&path);
        assert_eq!(loaded.theme, ThemeChoice::Dark);
        assert_eq!(
            loaded.monitoring_thresholds(),
            MonitoringThresholds::default()
        );
        cleanup(&path);
    }

    #[test]
    fn acknowledgement_storage_rejects_blank_oversized_and_unbounded_ids() {
        let mut preferences = UiPreferences::default();
        preferences.set_acknowledged_alerts(BTreeSet::from([
            String::new(),
            "   ".into(),
            "x".repeat(513),
            "session-a:heartbeat:stale".into(),
        ]));
        assert_eq!(
            preferences.acknowledged_alerts(),
            &BTreeSet::from(["session-a:heartbeat:stale".to_string()])
        );
        preferences
            .set_acknowledged_alerts((0..513).map(|i| format!("session-{i}:alert")).collect());
        assert!(preferences.acknowledged_alerts().is_empty());
    }

    #[test]
    fn unknown_fields_from_a_newer_version_are_ignored() {
        let path = temp_path("future");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, r#"{"theme":"dark","future":true}"#).unwrap();
        assert_eq!(UiPreferences::load(&path).theme, ThemeChoice::Dark);
        cleanup(&path);
    }

    #[test]
    fn saving_leaves_no_temp_file_behind() {
        let path = temp_path("atomic");
        UiPreferences::default().save(&path).unwrap();
        let leftovers = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .flatten()
            .filter(|e| e.path().extension().is_some_and(|x| x == "tmp"))
            .count();
        assert_eq!(leftovers, 0);
        cleanup(&path);
    }

    #[test]
    fn the_file_lives_in_the_apexes_directory() {
        assert_eq!(
            UiPreferences::default_path(Path::new("/home/x")),
            PathBuf::from("/home/x/.apexes/ui.json")
        );
    }
}
