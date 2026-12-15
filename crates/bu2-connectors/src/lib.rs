//! Source connectors: mail, notes, contacts, iMessage,
//! calendar, device. Modules move in from
//! services/mock-gateway during R0, one batch at a time.
pub mod contacts_source;
pub mod device_backend;
pub mod device_store;
#[cfg(target_os = "macos")]
pub mod eventkit_backend;
pub mod imessage_source;
pub mod mail_source;
pub mod notes_source;
pub mod vault_store;
pub mod location_source;
pub mod contacts_sync;
pub mod imessage_send;
pub mod imessage_sync;
pub mod mail_send;
pub mod mail_sync;
pub mod notes_sync;
pub mod calendar_backend;
pub mod calendar_store;
pub mod connector_store;
pub mod location_record;
pub mod mailbox_store;
pub mod source_registry;
