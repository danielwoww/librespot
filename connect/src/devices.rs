//! Read-only Connect roster and explicit transfer planning for an existing Spirc.
use crate::{
    core::Error,
    protocol::connect::{Cluster, DeviceInfo},
};
use std::collections::HashMap;

/// Devices and playback ownership reported by the existing Connect connection.
#[derive(Clone, Debug, Default)]
pub struct ConnectDevices {
    /// Authoritative player state, when supplied by Spotify.
    pub player_state: Option<crate::protocol::player::PlayerState>,
    /// Dealer connection that produced this roster.
    pub connection_generation: u64,
    /// Changes whenever ownership changes, including away and back.
    pub ownership_generation: u64,
    /// Server ordering watermark.
    pub changed_timestamp_ms: i64,
    /// The server's active device, including one hidden from a device picker.
    pub active_device_id: String,
    /// Whether the active device is playing rather than paused or stopped.
    pub is_playing: bool,
    /// Device IDs are the map keys, not the optional ID inside DeviceInfo.
    pub devices: HashMap<String, DeviceInfo>,
}

impl ConnectDevices {
    pub(crate) fn from_cluster_at(
        cluster: &Cluster,
        local: &DeviceInfo,
        connection: u64,
        previous: Option<&Self>,
    ) -> Option<Self> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static OWNERSHIP: AtomicU64 = AtomicU64::new(1);
        if let Some(previous) = previous {
            if previous.connection_generation == connection
                && cluster.changed_timestamp_ms > 0
                && cluster.changed_timestamp_ms < previous.changed_timestamp_ms
            {
                return None;
            }
        }
        let mut roster = Self::from_cluster(cluster, local);
        roster.connection_generation = connection;
        roster.ownership_generation = previous
            .filter(|p| p.active_device_id == roster.active_device_id && p.connection_generation == connection)
            .map(|p| p.ownership_generation)
            .unwrap_or_else(|| OWNERSHIP.fetch_add(1, Ordering::Relaxed));
        Some(roster)
    }

    pub(crate) fn from_cluster(cluster: &Cluster, local: &DeviceInfo) -> Self {
        let mut devices = cluster.device.clone();
        // A registered local device must remain selectable even if omitted from a cluster map.
        if !local.device_id.is_empty() {
            devices
                .entry(local.device_id.clone())
                .or_insert_with(|| local.clone());
        }
        Self {
            player_state: cluster.player_state.as_ref().cloned(),
            changed_timestamp_ms: cluster.changed_timestamp_ms,
            active_device_id: cluster.active_device_id.clone(),
            is_playing: cluster.player_state.is_playing && !cluster.player_state.is_paused,
            devices,
            ..Default::default()
        }
    }

    /// Whether a device belongs in a playback picker, rather than being an observer.
    pub fn is_visible(info: &DeviceInfo) -> bool {
        info.can_play
            && !info.is_offline
            && !info.capabilities.hidden
            && !info.capabilities.connect_disabled
    }

    /// Whether Spotify advertises a restriction on transferring to this device.
    pub fn is_restricted(id: &str, info: &DeviceInfo, local_id: &str) -> bool {
        !Self::is_visible(info)
            || (info.capabilities.restrict_to_local && id != local_id)
            || !info.disallow_transfer_reasons.is_empty()
            || !info.disallow_playback_reasons.is_empty()
    }

    /// Returns the source device, or None if the target already owns playback.
    pub(crate) fn transfer_source(
        &self,
        local_id: &str,
        target: &str,
    ) -> Result<Option<String>, Error> {
        validate_device_id(target)?;
        let info = self
            .devices
            .get(target)
            .ok_or_else(|| Error::not_found("Connect device is no longer available"))?;
        if Self::is_restricted(target, info, local_id) {
            return Err(Error::failed_precondition(
                "Connect device does not allow playback transfer",
            ));
        }
        if self.active_device_id == target {
            return Ok(None);
        }
        // Taking playback here uses librespot's self-to-self transfer flow, without Activate.
        if target == local_id {
            return Ok(Some(local_id.to_owned()));
        }
        if self.active_device_id.is_empty() {
            return Err(Error::failed_precondition(
                "There is no active playback to transfer",
            ));
        }
        validate_device_id(&self.active_device_id)?;
        Ok(Some(self.active_device_id.clone()))
    }
}

pub(crate) fn validate_device_id(id: &str) -> Result<(), Error> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(Error::invalid_argument("invalid Connect device ID"));
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct DeviceSnapshot {
    pub connection_generation: u64,
    pub devices: Option<ConnectDevices>,
}

impl DeviceSnapshot {
    pub fn current(&self, connection: Option<u64>) -> Result<ConnectDevices, Error> {
        if connection != Some(self.connection_generation) {
            return Err(Error::unavailable(
                "Connect device snapshot is from a disconnected connection",
            ));
        }
        self.devices
            .clone()
            .ok_or_else(|| Error::unavailable("Connect device state is unknown"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn roster(active: &str) -> ConnectDevices {
        let device = DeviceInfo {
            can_play: true,
            ..Default::default()
        };
        ConnectDevices {
            active_device_id: active.into(),
            devices: ["local", "remote", "speaker"]
                .into_iter()
                .map(|id| (id.into(), device.clone()))
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn transfer_plans_follow_the_active_device_and_use_self_to_self_for_takeover() {
        assert_eq!(
            roster("remote")
                .transfer_source("local", "speaker")
                .unwrap()
                .as_deref(),
            Some("remote")
        );
        assert_eq!(
            roster("local")
                .transfer_source("local", "speaker")
                .unwrap()
                .as_deref(),
            Some("local")
        );
        assert_eq!(
            roster("remote")
                .transfer_source("local", "local")
                .unwrap()
                .as_deref(),
            Some("local")
        );
        assert!(
            roster("speaker")
                .transfer_source("local", "speaker")
                .unwrap()
                .is_none()
        );
        assert!(roster("").transfer_source("local", "speaker").is_err());
    }

    #[test]
    fn unknown_restricted_offline_and_malformed_targets_cannot_receive_a_transfer() {
        let mut devices = roster("local");
        for target in ["missing", "", "../other", "bad?id", "bad%2Fid"] {
            assert!(devices.transfer_source("local", target).is_err());
        }
        devices
            .devices
            .get_mut("speaker")
            .unwrap()
            .disallow_transfer_reasons
            .push("restricted".into());
        assert!(devices.transfer_source("local", "speaker").is_err());
        let info = devices.devices.get_mut("remote").unwrap();
        info.is_offline = true;
        assert!(!ConnectDevices::is_visible(info));
        assert!(devices.transfer_source("local", "remote").is_err());
    }

    #[test]
    fn snapshots_never_treat_disconnects_or_missing_clusters_as_an_empty_idle_roster() {
        let snapshot = DeviceSnapshot {
            connection_generation: 7,
            devices: Some(roster("remote")),
        };
        assert!(snapshot.current(Some(7)).is_ok());
        assert!(snapshot.current(None).is_err());
        assert!(snapshot.current(Some(8)).is_err());
        assert!(
            DeviceSnapshot {
                devices: None,
                ..snapshot
            }
            .current(Some(7))
            .is_err()
        );
    }

    #[test]
    fn initial_cluster_includes_the_registered_local_device_without_changing_ownership() {
        let cluster = Cluster {
            active_device_id: "remote".into(),
            ..Default::default()
        };
        let local = DeviceInfo {
            device_id: "local".into(),
            can_play: true,
            ..Default::default()
        };
        let devices = ConnectDevices::from_cluster(&cluster, &local);
        assert!(devices.devices.contains_key("local"));
        assert_eq!(devices.active_device_id, "remote");
    }

    #[test]
    fn remote_snapshots_order_updates_and_version_ownership_not_every_position_tick() {
        let local = DeviceInfo { device_id: "local".into(), ..Default::default() };
        let mut cluster = Cluster { active_device_id: "remote".into(), changed_timestamp_ms: 100, ..Default::default() };
        let first = ConnectDevices::from_cluster_at(&cluster, &local, 7, None).unwrap();
        cluster.changed_timestamp_ms = 101;
        let tick = ConnectDevices::from_cluster_at(&cluster, &local, 7, Some(&first)).unwrap();
        assert_eq!(first.ownership_generation, tick.ownership_generation);
        cluster.changed_timestamp_ms = 99;
        assert!(ConnectDevices::from_cluster_at(&cluster, &local, 7, Some(&tick)).is_none());
        cluster.changed_timestamp_ms = 102;
        cluster.active_device_id = "local".into();
        let away = ConnectDevices::from_cluster_at(&cluster, &local, 7, Some(&tick)).unwrap();
        cluster.active_device_id = "remote".into();
        let back = ConnectDevices::from_cluster_at(&cluster, &local, 7, Some(&away)).unwrap();
        assert_ne!(first.ownership_generation, back.ownership_generation);
        let reconnected = ConnectDevices::from_cluster_at(&cluster, &local, 8, Some(&back)).unwrap();
        assert_ne!(back.ownership_generation, reconnected.ownership_generation);
        assert_eq!(reconnected.connection_generation, 8);
        let after_unknown = ConnectDevices::from_cluster_at(&cluster, &local, 8, None).unwrap();
        assert_ne!(reconnected.ownership_generation, after_unknown.ownership_generation);
    }
}
