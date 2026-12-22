use crate::bluetooth::aacp::AACPManager;
use crate::bluetooth::aacp::EarDetectionStatus;
use dbus::arg::{RefArg, Variant};
use dbus::blocking::Connection;
use dbus::blocking::stdintf::org_freedesktop_dbus::Properties;
use dbus::message::MatchRule;
use libpulse_binding::callbacks::ListResult;
use libpulse_binding::context::introspect::SinkInfo;
use libpulse_binding::context::{Context, FlagSet as ContextFlagSet};
use libpulse_binding::def::Retval;
use libpulse_binding::mainloop::standard::{IterateResult, Mainloop};
use libpulse_binding::operation::{Operation, State as OperationState};
use libpulse_binding::proplist::Proplist;
use libpulse_binding::volume::{ChannelVolumes, Volume};
use log::{debug, error, info, warn};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{Mutex, watch};

#[derive(Clone, Debug)]
struct OwnedCardInfo {
    index: u32,
    proplist: Proplist,
    profiles: Vec<String>,
    active_profile: Option<String>,
}

#[derive(Clone, Debug)]
struct OwnedSinkInfo {
    name: Option<String>,
    proplist: Proplist,
    volume: ChannelVolumes,
}

struct MediaControllerState {
    connected_device_mac: String,
    local_mac: String,
    is_playing: bool,
    paused_by_app_services: Vec<String>,
    old_in_ear_data: Vec<bool>,
    user_played_the_media: bool,
    i_paused_the_media: bool,
    ear_detection_enabled: bool,
    disconnect_when_not_wearing: bool,
    conv_original_volume: Option<u32>,
    conv_conversation_started: bool,
    playback_listener_running: bool,
}

impl MediaControllerState {
    fn new() -> Self {
        MediaControllerState {
            connected_device_mac: String::new(),
            local_mac: String::new(),
            is_playing: false,
            paused_by_app_services: Vec::new(),
            old_in_ear_data: vec![false, false],
            user_played_the_media: false,
            i_paused_the_media: false,
            ear_detection_enabled: true,
            disconnect_when_not_wearing: true,
            conv_original_volume: None,
            conv_conversation_started: false,
            playback_listener_running: false,
        }
    }
}

#[derive(Clone)]
pub struct MediaController {
    state: Arc<Mutex<MediaControllerState>>,
}

impl MediaController {
    pub fn new(connected_mac: String, local_mac: String) -> Self {
        let mut state = MediaControllerState::new();
        state.connected_device_mac = connected_mac;
        state.local_mac = local_mac;
        MediaController {
            state: Arc::new(Mutex::new(state)),
        }
    }

    pub async fn start_playback_listener(
        &self,
        aacp_manager: AACPManager,
        control_tx: tokio::sync::mpsc::UnboundedSender<(
            crate::bluetooth::aacp::ControlCommandIdentifiers,
            Vec<u8>,
        )>,
    ) {
        let mut state = self.state.lock().await;
        if state.playback_listener_running {
            debug!("Playback listener already running");
            return;
        }
        state.playback_listener_running = true;
        drop(state);

        let controller_clone = self.clone();
        tokio::spawn(async move {
            controller_clone
                .playback_listener_loop(aacp_manager, control_tx)
                .await;
        });
    }

    async fn playback_listener_loop(
        &self,
        aacp_manager: AACPManager,
        control_tx: tokio::sync::mpsc::UnboundedSender<(
            crate::bluetooth::aacp::ControlCommandIdentifiers,
            Vec<u8>,
        )>,
    ) {
        info!("Starting playback listener");
        let mut playback = playback_watch();
        // Media that was already playing is the baseline, not a new start.
        let mut was_playing = match playback.wait_for(|p| p.is_some()).await {
            Ok(p) => *p == Some(true),
            Err(_) => return,
        };
        self.state.lock().await.is_playing = was_playing;

        loop {
            tokio::select! {
                _ = aacp_manager.closed() => break,
                changed = playback.changed() => if changed.is_err() { break },
            }
            let is_playing = *playback.borrow_and_update() == Some(true);
            let local_mac = {
                let mut state = self.state.lock().await;
                state.is_playing = is_playing;
                state.local_mac.clone()
            };
            let started = is_playing && !was_playing;
            was_playing = is_playing;
            if !started {
                continue;
            }

            // Copy what is needed and release the lock: the send_* calls below take it too.
            let (in_ear, connected_devices) = {
                let state = aacp_manager.state.lock().await;
                (
                    state
                        .ear_detection_status
                        .contains(&EarDetectionStatus::InEar),
                    state.connected_devices.clone(),
                )
            };
            if !in_ear {
                info!("Media playback started but buds not in ear, skipping takeover");
                continue;
            }
            info!("Media playback started, taking ownership and activating a2dp");
            let _ = control_tx.send((
                crate::bluetooth::aacp::ControlCommandIdentifiers::OwnsConnection,
                vec![0x01],
            ));
            self.activate_a2dp_profile().await;

            for device in connected_devices.iter().filter(|d| d.mac != local_mac) {
                info!("Asking {} to hand over the AirPods", device.mac);
                if let Err(e) = aacp_manager
                    .send_media_information(&local_mac, &device.mac, true)
                    .await
                {
                    error!("Failed to send media information to {}: {}", device.mac, e);
                }
                if let Err(e) = aacp_manager.send_smart_routing_show_ui(&device.mac).await {
                    error!("Failed to send smart routing show ui to {}: {}", device.mac, e);
                }
                if let Err(e) = aacp_manager.send_hijack_request(&device.mac).await {
                    error!("Failed to send hijack request to {}: {}", device.mac, e);
                }
            }
            debug!("completed playback takeover process");
        }
        self.state.lock().await.playback_listener_running = false;
        info!("Playback listener stopped");
    }

    fn check_if_playing(conn: &Connection) -> bool {
        Self::list_mpris_services(conn).iter().any(|service| {
            let proxy = conn.with_proxy(service, "/org/mpris/MediaPlayer2", Duration::from_secs(5));
            proxy
                .get::<String>("org.mpris.MediaPlayer2.Player", "PlaybackStatus")
                .map(|s| s == "Playing")
                .unwrap_or(false)
        })
    }

    fn is_kdeconnect_service(service: &str) -> bool {
        service.starts_with("org.mpris.MediaPlayer2.kdeconnect.mpris_")
    }

    pub async fn handle_ear_detection(
        &self,
        old_statuses: Vec<EarDetectionStatus>,
        new_statuses: Vec<EarDetectionStatus>,
    ) {
        debug!(
            "Entering handle_ear_detection with old_statuses: {:?}, new_statuses: {:?}",
            old_statuses, new_statuses
        );

        let old_in_ear_data: Vec<bool> = old_statuses
            .iter()
            .map(|s| *s == EarDetectionStatus::InEar)
            .collect();
        let new_in_ear_data: Vec<bool> = new_statuses
            .iter()
            .map(|s| *s == EarDetectionStatus::InEar)
            .collect();

        let in_ear = new_in_ear_data.iter().all(|&b| b);
        let old_all_out = old_in_ear_data.iter().all(|&b| !b);
        let new_has_at_least_one_in = new_in_ear_data.iter().any(|&b| b);
        let new_all_out = new_in_ear_data.iter().all(|&b| !b);

        debug!(
            "Computed states: in_ear={}, old_all_out={}, new_has_at_least_one_in={}, new_all_out={}",
            in_ear, old_all_out, new_has_at_least_one_in, new_all_out
        );

        {
            let state = self.state.lock().await;
            if !state.ear_detection_enabled {
                debug!("Ear detection disabled, skipping");
                return;
            }
        }

        if new_has_at_least_one_in && old_all_out {
            debug!("Condition met: buds inserted, activating A2DP and checking play state");
            self.activate_a2dp_profile().await;
            {
                let mut state = self.state.lock().await;
                if state.is_playing {
                    state.user_played_the_media = true;
                    debug!("Set user_played_the_media to true as media was playing");
                }
            }
        } else if new_all_out {
            debug!("Condition met: buds removed, pausing media");
            self.pause().await;
            {
                let state = self.state.lock().await;
                if state.disconnect_when_not_wearing {
                    debug!("Disconnect when not wearing enabled, deactivating A2DP");
                    drop(state);
                    self.deactivate_a2dp_profile().await;
                }
            }
        }

        let reset_user_played = (old_in_ear_data.iter().any(|&b| !b)
            && new_in_ear_data.iter().all(|&b| b))
            || (new_in_ear_data.iter().any(|&b| !b) && old_in_ear_data.iter().all(|&b| b));
        if reset_user_played {
            debug!("Transition detected, resetting user_played_the_media");
            let mut state = self.state.lock().await;
            state.user_played_the_media = false;
        }

        info!(
            "Ear Detection - old_in_ear_data: {:?}, new_in_ear_data: {:?}",
            old_in_ear_data, new_in_ear_data
        );

        let mut old_sorted = old_in_ear_data.clone();
        old_sorted.sort();
        let mut new_sorted = new_in_ear_data.clone();
        new_sorted.sort();
        if new_sorted != old_sorted {
            debug!("Ear data changed, checking resume/pause logic");
            if in_ear {
                debug!("Resuming media as buds are in ear");
                self.resume().await;
                self.state.lock().await.i_paused_the_media = false;
            } else if !old_all_out {
                debug!("Pausing media as buds are not fully in ear");
                self.pause().await;
                self.state.lock().await.i_paused_the_media = true;
            } else {
                debug!("Playing media");
                self.resume().await;
                self.state.lock().await.i_paused_the_media = false;
            }
        }

        {
            let mut state = self.state.lock().await;
            state.old_in_ear_data = new_in_ear_data;
            debug!("Updated old_in_ear_data to {:?}", state.old_in_ear_data);
        }
    }

    pub async fn activate_a2dp_profile(&self) {
        debug!("Entering activate_a2dp_profile");
        let mac = self.state.lock().await.connected_device_mac.clone();
        if mac.is_empty() {
            warn!("Connected device MAC is empty, cannot activate A2DP profile");
            return;
        }

        let already_there = find_card(&mac).await;
        let is_new = already_there.is_none();
        let card = match already_there {
            Some(card) => Some(card),
            None => wait_for_card(&mac).await,
        };
        let Some(mut card) = card else {
            warn!("No audio card for {}, cannot activate A2DP profile", mac);
            return;
        };
        if is_new {
            // The session manager is about to pick a profile for a new card. Setting one at
            // the same moment restarts the stream and delays sound by seconds.
            for _ in 0..10 {
                if card.active_profile.as_deref().is_some_and(|p| p != "off") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                card = find_card(&mac).await.unwrap_or(card);
            }
        }
        if preferred_a2dp_profile(&card.profiles).is_none() {
            warn!("A2DP profile not available, attempting to restart WirePlumber");
            if !self.restart_wire_plumber().await {
                return;
            }
            // The card gets a new index after the restart.
            match wait_for_card(&mac).await {
                Some(c) => card = c,
                None => {
                    error!("Audio card did not come back after WirePlumber restart");
                    return;
                }
            }
        }
        let Some(profile) = preferred_a2dp_profile(&card.profiles) else {
            error!("No suitable A2DP profile found");
            return;
        };
        if card.active_profile.as_deref() == Some(profile) {
            debug!("A2DP profile {} is already active", profile);
            return;
        }

        info!("Activating A2DP profile for AirPods: {}", profile);
        let index = card.index;
        if tokio::task::spawn_blocking(move || set_card_profile_sync(index, profile))
            .await
            .unwrap_or(false)
        {
            info!("Successfully activated A2DP profile: {}", profile);
        } else {
            warn!("Failed to activate A2DP profile: {}", profile);
        }
    }

    async fn pause(&self) {
        debug!("Pausing playback");

        let paused_services = tokio::task::spawn_blocking(|| {
            let conn = match Connection::new_session() {
                Ok(c) => c,
                Err(_) => return vec![],
            };
            let mut paused_services = Vec::new();

            for service in Self::list_mpris_services(&conn) {
                debug!("Checking playback status for service: {}", service);
                let proxy = conn.with_proxy(
                    &service,
                    "/org/mpris/MediaPlayer2",
                    Duration::from_secs(5),
                );

                if let Ok(playback_status) =
                    proxy.get::<String>("org.mpris.MediaPlayer2.Player", "PlaybackStatus")
                    && playback_status == "Playing"
                {
                    if proxy
                        .method_call::<(), _, &str, &str>(
                            "org.mpris.MediaPlayer2.Player",
                            "Pause",
                            (),
                        )
                        .is_ok()
                    {
                        info!("Paused playback for: {}", service);
                        paused_services.push(service);
                    } else {
                        error!("Failed to pause {}", service);
                    }
                }
            }

            paused_services
        })
            .await
            .unwrap();

        if !paused_services.is_empty() {
            info!("Paused {} media player(s) via DBus", paused_services.len());
            let mut state = self.state.lock().await;
            state.paused_by_app_services = paused_services;
            state.is_playing = false;
        } else {
            info!("No playing media players found to pause");
        }
    }

    pub async fn pause_all_media(&self) {
        debug!("Pausing all media (without tracking for resume)");

        let paused_count = tokio::task::spawn_blocking(|| {
            let conn = match Connection::new_session() {
                Ok(c) => c,
                Err(_) => return 0,
            };
            let mut paused_count = 0;

            for service in Self::list_mpris_services(&conn) {
                let proxy =
                    conn.with_proxy(&service, "/org/mpris/MediaPlayer2", Duration::from_secs(5));
                if let Ok(playback_status) =
                    proxy.get::<String>("org.mpris.MediaPlayer2.Player", "PlaybackStatus")
                    && playback_status == "Playing"
                {
                    if proxy
                        .method_call::<(), _, &str, &str>(
                            "org.mpris.MediaPlayer2.Player",
                            "Pause",
                            (),
                        )
                        .is_ok()
                    {
                        info!("Paused playback for: {}", service);
                        paused_count += 1;
                    } else {
                        error!("Failed to pause {}", service);
                    }
                }
            }
            paused_count
        })
            .await
            .unwrap();

        if paused_count > 0 {
            info!("Paused {} media player(s) due to ownership loss", paused_count);
            self.state.lock().await.is_playing = false;
        } else {
            debug!("No playing media players found to pause");
        }
    }

    async fn resume(&self) {
        debug!("Resuming playback");
        let services = self.state.lock().await.paused_by_app_services.clone();

        if services.is_empty() {
            debug!("No services to resume");
            return;
        }

        let resumed_count = tokio::task::spawn_blocking(move || {
            let conn = match Connection::new_session() {
                Ok(c) => c,
                Err(_) => return 0,
            };
            let mut resumed_count = 0;
            for service in services {
                let proxy =
                    conn.with_proxy(&service, "/org/mpris/MediaPlayer2", Duration::from_secs(5));
                if proxy
                    .method_call::<(), _, &str, &str>("org.mpris.MediaPlayer2.Player", "Play", ())
                    .is_ok()
                {
                    info!("Resumed playback for: {}", service);
                    resumed_count += 1;
                } else {
                    warn!("Failed to resume {}", service);
                }
            }
            resumed_count
        })
            .await
            .unwrap();

        if resumed_count > 0 {
            info!("Resumed {} media player(s) via DBus", resumed_count);
            self.state.lock().await.paused_by_app_services.clear();
        } else {
            error!("Failed to resume any media players via DBus");
        }
    }

    pub async fn next_track(&self) {
        info!("Skipping to next track");
        self.mpris_command("Next").await;
    }

    pub async fn previous_track(&self) {
        info!("Going to previous track");
        self.mpris_command("Previous").await;
    }

    async fn restart_wire_plumber(&self) -> bool {
        info!("Restarting WirePlumber to rediscover A2DP profiles");
        let result = tokio::process::Command::new("systemctl")
            .args(["--user", "restart", "wireplumber"])
            .output()
            .await;

        match result {
            Ok(output) if output.status.success() => {
                info!("WirePlumber restarted successfully");
                tokio::time::sleep(Duration::from_secs(2)).await;
                true
            }
            _ => {
                error!("Failed to restart WirePlumber. Do you use wireplumber?");
                false
            }
        }
    }

    pub async fn deactivate_a2dp_profile(&self) {
        debug!("Entering deactivate_a2dp_profile");
        let mac = self.state.lock().await.connected_device_mac.clone();
        let Some(card) = find_card(&mac).await else {
            debug!("No audio card for {}, nothing to deactivate", mac);
            return;
        };

        info!("Deactivating A2DP profile for AirPods by setting to off");
        let index = card.index;
        if tokio::task::spawn_blocking(move || set_card_profile_sync(index, "off"))
            .await
            .unwrap_or(false)
        {
            info!("Successfully deactivated A2DP profile");
        } else {
            warn!("Failed to deactivate A2DP profile");
        }
    }

    pub async fn handle_conversational_awareness(&self, status: u8) {
        debug!("Entering handle_conversational_awareness with status: {}", status);
        if !matches!(status, 1..=4 | 6 | 7) {
            return; // nothing to do, so do not query the sound server
        }

        let mac = self.state.lock().await.connected_device_mac.clone();
        if mac.is_empty() {
            debug!("No connected device MAC, skipping conversational awareness");
            return;
        }

        let sink = match get_sink_name_by_mac(&mac).await {
            Some(s) => s,
            None => {
                warn!(
                    "Could not find sink for MAC {}, skipping conversational awareness",
                    mac
                );
                return;
            }
        };

        let current_volume_opt = tokio::task::spawn_blocking({
            let sink = sink.clone();
            move || get_sink_volume_percent_by_name_sync(&sink)
        })
            .await
            .unwrap_or(None);

        match status {
            1 => {
                let original = current_volume_opt.unwrap_or(0);
                debug!("Conversation start (1). Current volume: {}", original);
                {
                    let mut state = self.state.lock().await;
                    if !state.conv_conversation_started {
                        state.conv_original_volume = Some(original);
                        state.conv_conversation_started = true;
                    } else {
                        debug!(
                            "Conversation already started; not overwriting conv_original_volume"
                        );
                    }
                }
                if original > 25 {
                    let sink_clone = sink.clone();
                    tokio::task::spawn_blocking(move || transition_sink_volume(&sink_clone, 25))
                        .await
                        .unwrap_or(false);
                    info!(
                        "Conversation start: lowered volume to 25% (original {})",
                        original
                    );
                } else {
                    debug!("Original volume {} <= 25, not reducing to 25", original);
                }
            }
            2 => {
                let original = self.state.lock().await.conv_original_volume;
                if let Some(orig) = original {
                    debug!("Conversation reduce (2). Original: {}", orig);
                    if orig > 15 {
                        let sink_clone = sink.clone();
                        tokio::task::spawn_blocking(move || {
                            transition_sink_volume(&sink_clone, 15)
                        })
                            .await
                            .unwrap_or(false);
                        info!(
                            "Conversation reduce: lowered volume to 15% (original {})",
                            orig
                        );
                    } else {
                        debug!("Original {} <= 15, not reducing to 15", orig);
                    }
                } else {
                    debug!("No original volume known for status 2, skipping");
                }
            }
            3 => {
                let (conv_started, conv_original) = {
                    let state = self.state.lock().await;
                    (state.conv_conversation_started, state.conv_original_volume)
                };
                if !conv_started {
                    debug!("Received status 3 but conversation was not started; ignoring increase");
                    return;
                }
                if let Some(orig) = conv_original {
                    let target = orig.min(25);
                    let sink_clone = sink.clone();
                    tokio::task::spawn_blocking(move || transition_sink_volume(&sink_clone, target))
                        .await
                        .unwrap_or(false);
                    info!(
                        "Conversation partial increase (3): set volume to {} (original {})",
                        target, orig
                    );
                } else if let Some(orig_from_current) = current_volume_opt {
                    let target = orig_from_current.min(25);
                    let sink_clone = sink.clone();
                    tokio::task::spawn_blocking(move || transition_sink_volume(&sink_clone, target))
                        .await
                        .unwrap_or(false);
                    info!(
                        "Conversation partial increase (3) with fallback current: set volume to {} (measured {})",
                        target, orig_from_current
                    );
                } else {
                    debug!("No original volume known for status 3, skipping");
                }
            }
            4 | 6 | 7 => {
                debug!("Conversation end ({}), restoring volume if needed", status);
                self.restore_volume_if_needed(&sink).await;
            }
            _ => {
                debug!("Conversation status ({}), ignoring", status);
            }
        }
    }

    async fn mpris_command(&self, command: &'static str) {
        tokio::task::spawn_blocking(move || {
            let conn = match Connection::new_session() {
                Ok(c) => c,
                Err(_) => return,
            };

            let services = Self::list_mpris_services(&conn);
            let mut playing = None;
            let mut fallback = None;

            for service in &services {
                let proxy =
                    conn.with_proxy(service, "/org/mpris/MediaPlayer2", Duration::from_secs(5));
                if let Ok(status) =
                    proxy.get::<String>("org.mpris.MediaPlayer2.Player", "PlaybackStatus")
                {
                    if status == "Playing" && playing.is_none() {
                        playing = Some(service);
                    }
                }
                if fallback.is_none() {
                    fallback = Some(service);
                }
            }

            if let Some(service) = playing.or(fallback) {
                let proxy =
                    conn.with_proxy(service, "/org/mpris/MediaPlayer2", Duration::from_secs(5));
                if proxy
                    .method_call::<(), _, &str, &str>(
                        "org.mpris.MediaPlayer2.Player",
                        command,
                        (),
                    )
                    .is_ok()
                {
                    info!("Sent {} to: {}", command, service);
                } else {
                    debug!("Failed to send {} to: {}", command, service);
                }
            }
        })
            .await
            .unwrap();
    }

    async fn restore_volume_if_needed(&self, sink: &str) {
        let maybe_original = {
            let mut state = self.state.lock().await;
            if state.conv_conversation_started {
                let orig = state.conv_original_volume;
                state.conv_original_volume = None;
                state.conv_conversation_started = false;
                orig
            } else {
                return;
            }
        };

        if let Some(orig) = maybe_original {
            let sink = sink.to_string();
            tokio::task::spawn_blocking(move || transition_sink_volume(&sink, orig))
                .await
                .unwrap_or(false);
        }
    }

    fn list_mpris_services(conn: &Connection) -> Vec<String> {
        let proxy = conn.with_proxy(
            "org.freedesktop.DBus",
            "/org/freedesktop/DBus",
            Duration::from_secs(5),
        );

        let (names,): (Vec<String>,) =
            match proxy.method_call("org.freedesktop.DBus", "ListNames", ()) {
                Ok(n) => n,
                Err(_) => return vec![],
            };

        names
            .into_iter()
            .filter(|s| {
                s.starts_with("org.mpris.MediaPlayer2.") && !Self::is_kdeconnect_service(s)
            })
            .collect()
    }
}

// --- Playback watching ---

/// Whether any media player is playing, or None until first checked. One thread serves the whole app; it sleeps
/// until D-Bus reports a change instead of polling.
fn playback_watch() -> watch::Receiver<Option<bool>> {
    static PLAYBACK: OnceLock<watch::Receiver<Option<bool>>> = OnceLock::new();
    PLAYBACK
        .get_or_init(|| {
            let (tx, rx) = watch::channel(None);
            std::thread::spawn(move || {
                loop {
                    if let Err(e) = watch_playback(&tx) {
                        warn!("Watching media players failed, retrying: {}", e);
                    }
                    std::thread::sleep(Duration::from_secs(5));
                }
            });
            rx
        })
        .clone()
}

fn watch_playback(tx: &watch::Sender<Option<bool>>) -> Result<(), dbus::Error> {
    let conn = Connection::new_session()?;
    let changed = Arc::new(AtomicBool::new(true)); // read the state once at the start

    let flag = changed.clone();
    let rule = MatchRule::new_signal("org.freedesktop.DBus.Properties", "PropertiesChanged")
        .with_path("/org/mpris/MediaPlayer2");
    conn.add_match(rule, move |_: (), _, msg| {
        if let Ok((_, props)) = msg.read2::<String, HashMap<String, Variant<Box<dyn RefArg>>>>()
            && props.contains_key("PlaybackStatus")
        {
            flag.store(true, Ordering::Relaxed);
        }
        true
    })?;

    let flag = changed.clone();
    let rule = MatchRule::new_signal("org.freedesktop.DBus", "NameOwnerChanged");
    conn.add_match(rule, move |(name,): (String,), _, _| {
        if name.starts_with("org.mpris.MediaPlayer2.") {
            flag.store(true, Ordering::Relaxed);
        }
        true
    })?;

    loop {
        // Signals can also arrive while the players are being asked.
        while changed.swap(false, Ordering::Relaxed) {
            let playing = Some(MediaController::check_if_playing(&conn));
            tx.send_if_modified(|p| std::mem::replace(p, playing) != playing);
        }
        conn.process(Duration::from_secs(3600))?;
    }
}

// --- PulseAudio helpers ---

/// Best A2DP profile a card offers, in order of preference.
fn preferred_a2dp_profile(profiles: &[String]) -> Option<&'static str> {
    ["a2dp-sink-sbc_xq", "a2dp-sink-sbc", "a2dp-sink"]
        .into_iter()
        .find(|wanted| profiles.iter().any(|p| p == wanted))
}

async fn find_card(mac: &str) -> Option<OwnedCardInfo> {
    if mac.is_empty() {
        return None;
    }
    let mac = mac.to_string();
    tokio::task::spawn_blocking(move || {
        get_card_info_list_sync().into_iter().find(|card| {
            card.proplist
                .get_str("device.string")
                .is_some_and(|s| s.contains(&mac))
        })
    })
    .await
    .unwrap_or(None)
}

/// The sound server creates the card a few seconds after Bluetooth connects.
async fn wait_for_card(mac: &str) -> Option<OwnedCardInfo> {
    for _ in 0..12 {
        if let Some(card) = find_card(mac).await {
            return Some(card);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    None
}

fn pulse_connect() -> Option<(Mainloop, Context)> {
    let mut mainloop = Mainloop::new()?;
    let mut context = Context::new(&mainloop, "LibrePods")?;
    context.connect(None, ContextFlagSet::NOAUTOSPAWN, None).ok()?;
    loop {
        match context.get_state() {
            libpulse_binding::context::State::Ready => break,
            libpulse_binding::context::State::Failed
            | libpulse_binding::context::State::Terminated => return None,
            _ => {}
        }
        if !matches!(mainloop.iterate(true), IterateResult::Success(_)) {
            return None;
        }
    }
    Some((mainloop, context))
}

/// Sleeps until the operation is finished. False if the connection broke.
fn wait_for<T: ?Sized>(mainloop: &mut Mainloop, op: &Operation<T>) -> bool {
    while op.get_state() == OperationState::Running {
        if !matches!(mainloop.iterate(true), IterateResult::Success(_)) {
            return false;
        }
    }
    op.get_state() == OperationState::Done
}

fn get_card_info_list_sync() -> Vec<OwnedCardInfo> {
    let (mut mainloop, context) = match pulse_connect() {
        Some(c) => c,
        None => return vec![],
    };

    let introspector = context.introspect();
    let cards: Rc<RefCell<Vec<OwnedCardInfo>>> = Rc::new(RefCell::new(Vec::new()));
    let op = introspector.get_card_info_list({
        let cards = cards.clone();
        move |result| {
            if let ListResult::Item(item) = result {
                let profiles = item
                    .profiles
                    .iter()
                    .filter_map(|p| p.name.as_ref().map(|n| n.to_string()))
                    .collect();
                cards.borrow_mut().push(OwnedCardInfo {
                    index: item.index,
                    proplist: item.proplist.clone(),
                    profiles,
                    active_profile: item
                        .active_profile
                        .as_ref()
                        .and_then(|p| p.name.as_ref().map(|n| n.to_string())),
                });
            }
        }
    });

    wait_for(&mut mainloop, &op);
    mainloop.quit(Retval(0));
    Rc::try_unwrap(cards).unwrap().into_inner()
}

fn get_sink_volume_percent_by_name_sync(sink_name: &str) -> Option<u32> {
    let (mut mainloop, context) = pulse_connect()?;
    let introspector = context.introspect();
    let sink_info: Rc<RefCell<Option<OwnedSinkInfo>>> = Rc::new(RefCell::new(None));
    let op = introspector.get_sink_info_by_name(sink_name, {
        let sink_info = sink_info.clone();
        move |result: ListResult<&SinkInfo>| {
            if let ListResult::Item(item) = result {
                *sink_info.borrow_mut() = Some(OwnedSinkInfo {
                    name: item.name.as_ref().map(|s| s.to_string()),
                    proplist: item.proplist.clone(),
                    volume: item.volume,
                });
            }
        }
    });
    wait_for(&mut mainloop, &op);
    mainloop.quit(Retval(0));

    let borrowed = sink_info.borrow();
    let info = borrowed.as_ref()?;
    let channels = info.volume.len();
    if channels == 0 {
        return None;
    }
    let total: f64 = info.volume.get().iter().map(|v| v.0 as f64).sum();
    let percent = ((total / channels as f64 / Volume::NORMAL.0 as f64) * 100.0).round() as u32;
    Some(percent)
}

fn set_card_profile_sync(card_index: u32, profile_name: &str) -> bool {
    let (mut mainloop, context) = match pulse_connect() {
        Some(c) => c,
        None => return false,
    };
    let mut introspector = context.introspect();
    let ok = Rc::new(RefCell::new(false));
    let op = introspector.set_card_profile_by_index(
        card_index,
        profile_name,
        Some(Box::new({
            let ok = ok.clone();
            move |success| *ok.borrow_mut() = success
        })),
    );
    wait_for(&mut mainloop, &op);
    mainloop.quit(Retval(0));
    let ok = *ok.borrow();
    ok
}

pub fn transition_sink_volume(sink_name: &str, target_volume: u32) -> bool {
    let (mut mainloop, context) = match pulse_connect() {
        Some(c) => c,
        None => return false,
    };
    let mut introspector = context.introspect();
    let sink_info: Rc<RefCell<Option<OwnedSinkInfo>>> = Rc::new(RefCell::new(None));
    let op = introspector.get_sink_info_by_name(sink_name, {
        let sink_info = sink_info.clone();
        move |result: ListResult<&SinkInfo>| {
            if let ListResult::Item(item) = result {
                *sink_info.borrow_mut() = Some(OwnedSinkInfo {
                    name: item.name.as_ref().map(|s| s.to_string()),
                    proplist: item.proplist.clone(),
                    volume: item.volume,
                });
            }
        }
    });
    wait_for(&mut mainloop, &op);

    if let Some(info) = sink_info.borrow().as_ref() {
        let channels = info.volume.len();
        let mut new_volumes = ChannelVolumes::default();
        let raw =
            (((target_volume as f64) / 100.0) * Volume::NORMAL.0.as_f64().unwrap()).round() as u32;
        new_volumes.set(channels, Volume(raw));

        let op = introspector.set_sink_volume_by_name(sink_name, &new_volumes, None);
        wait_for(&mut mainloop, &op);
        mainloop.quit(Retval(0));
        true
    } else {
        error!("Sink not found: {}", sink_name);
        false
    }
}

async fn get_sink_name_by_mac(mac: &str) -> Option<String> {
    if mac.is_empty() {
        return None;
    }
    let mac_clone = mac.to_string();

    tokio::task::spawn_blocking(move || {
        let (mut mainloop, context) = pulse_connect()?;
        let introspector = context.introspect();
        let sink_list: Rc<RefCell<Vec<OwnedSinkInfo>>> = Rc::new(RefCell::new(Vec::new()));
        let op = introspector.get_sink_info_list({
            let sink_list = sink_list.clone();
            move |result: ListResult<&SinkInfo>| {
                if let ListResult::Item(item) = result {
                    sink_list.borrow_mut().push(OwnedSinkInfo {
                        name: item.name.as_ref().map(|s| s.to_string()),
                        proplist: item.proplist.clone(),
                        volume: item.volume,
                    });
                }
            }
        });
        wait_for(&mut mainloop, &op);
        mainloop.quit(Retval(0));

        for sink in sink_list.borrow().iter() {
            if let Some(device_string) = sink.proplist.get_str("device.string")
                && device_string.to_uppercase().contains(&mac_clone.to_uppercase())
                && let Some(name) = &sink.name
            {
                info!("Found sink name for MAC {}: {}", mac_clone, name);
                return Some(name.to_string());
            }
            if let Some(bluez_path) = sink.proplist.get_str("bluez.path") {
                let mac_from_path = bluez_path
                    .split('/')
                    .next_back()
                    .unwrap_or("")
                    .replace("dev_", "")
                    .replace('_', ":");
                if mac_from_path.eq_ignore_ascii_case(&mac_clone)
                    && let Some(name) = &sink.name
                {
                    info!("Found sink name for MAC {}: {}", mac_clone, name);
                    return Some(name.to_string());
                }
            }
        }
        error!("No matching sink found for MAC address: {}", mac_clone);
        None
    })
        .await
        .unwrap_or(None)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_sbc_xq_and_never_picks_headset_profiles() {
        let p = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        assert_eq!(
            preferred_a2dp_profile(&p(&["off", "a2dp-sink", "a2dp-sink-sbc_xq"])),
            Some("a2dp-sink-sbc_xq")
        );
        assert_eq!(preferred_a2dp_profile(&p(&["off", "a2dp-sink"])), Some("a2dp-sink"));
        assert_eq!(preferred_a2dp_profile(&p(&["off", "headset-head-unit"])), None);
    }

    // Needs its own bus: dbus-run-session -- cargo test -- --ignored
    #[test]
    #[ignore]
    fn playback_watch_follows_players() {
        let rx = playback_watch();
        let until = |want: bool| {
            for _ in 0..100 {
                if *rx.borrow() == Some(want) {
                    return true;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            false
        };
        let player = Connection::new_session().unwrap();
        let status = Arc::new(std::sync::Mutex::new("Paused"));
        let answer = status.clone();
        dbus::channel::MatchingReceiver::start_receive(
            &player,
            MatchRule::new_method_call(),
            Box::new(move |msg, conn| {
                let reply = msg.method_return().append1(Variant(*answer.lock().unwrap()));
                let _ = dbus::channel::Sender::send(conn, reply);
                true
            }),
        );
        player.request_name("org.mpris.MediaPlayer2.test", false, true, false).unwrap();
        let set = |value: &'static str| {
            *status.lock().unwrap() = value;
            let mut props: HashMap<&str, Variant<&str>> = HashMap::new();
            props.insert("PlaybackStatus", Variant(value));
            let msg = dbus::Message::new_signal(
                "/org/mpris/MediaPlayer2",
                "org.freedesktop.DBus.Properties",
                "PropertiesChanged",
            )
            .unwrap()
            .append3("org.mpris.MediaPlayer2.Player", props, Vec::<String>::new());
            dbus::channel::Sender::send(&player, msg).unwrap();
            for _ in 0..10 {
                player.process(Duration::from_millis(20)).unwrap();
            }
        };
        set("Playing");
        assert!(until(true));
        set("Paused");
        assert!(until(false));
        set("Playing");
        assert!(until(true));
        drop(player); // closing the player counts as stopping
        assert!(until(false));
    }
}
