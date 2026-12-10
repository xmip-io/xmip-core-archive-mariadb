#![forbid(unsafe_code)]

//! `MariaDB` archive: the [`Dialect`] the archive capability's
//! `SqlArchive` keeps each retained item in an archive table with, as
//! `SqlArchive::<MariaDb>`.
//!
//! The store, the row, the SELECT and the receipt are the capability's
//! (`archive::sql`, ADR-0044); only the dialect is this crate's — backtick
//! identifiers, literals in the mode the session reads (a backslash
//! escaped, or itself under `NO_BACKSLASH_ESCAPES`; a quote doubled), the
//! bytes going in as the `X'…'` hexadecimal literal a BLOB stores as the
//! bytes and coming back spelled out — `CONCAT('0x', HEX(bytes))` —
//! because the text protocol hands a BLOB over raw and the row reader
//! would take it for text, `archived_at` as a `DATETIME` literal in UTC,
//! and the new row's id asked for afterwards with [`LAST_INSERT_ID`] on
//! the connection that inserted. The connection is
//! `xmip-core-library-mariadb`'s — the text protocol, the one protocol the
//! `MariaDB` transport speaks too — logged in with no secret, the empty
//! answer an account without a password takes. A password is said by a login
//! plugin's presenter alone, each in its mechanism's module (ADR-0068,
//! amendment 2026-12-04), and the archive capability is handed none: one
//! given is refused in words, never sent. The table is the operator's to
//! create; this is the shape it is written for:
//!
//! ```sql
//! CREATE TABLE archive (
//!     id          BIGINT AUTO_INCREMENT PRIMARY KEY,
//!     data_type   TEXT NOT NULL,
//!     identifier  TEXT NOT NULL,
//!     bytes       LONGBLOB NOT NULL,
//!     metadata    TEXT NOT NULL,
//!     archived_at DATETIME NOT NULL
//! );
//! ```
//!
//! The receipt is `mariadb://<server>/<database>/<table>?id=<n>`.

use archive::ArchiveError;
use archive::sql::{Database, Row, Server, first_cell};
use mariadb::{Client, Logon, NoSecret};
use sql::{Dialect, MARIADB};

/// The statement that asks for the id the last insert on this connection
/// made, since the protocol's answer to the INSERT carries it and the
/// library's [`mariadb::QueryResult`] does not.
pub const LAST_INSERT_ID: &str = "SELECT LAST_INSERT_ID()";

/// What `MariaDB` does its own way.
#[derive(Debug)]
pub struct MariaDb;

impl Database for MariaDb {
    const SCHEME: &'static str = "mariadb";
    const DIALECT: Dialect = MARIADB;
    type Connection = Client;

    fn archived_at(unix_seconds: i64) -> String {
        archive::timestamp::datetime_utc(unix_seconds)
    }

    /// The mode the session reads (`mariadb::Client::dialect`): a backslash
    /// escaped, or itself under `NO_BACKSLASH_ESCAPES`.
    fn dialect(client: &Client) -> Dialect {
        *client.dialect()
    }

    /// With no secret; a password is refused, never sent.
    fn connect(server: &Server) -> Result<Client, ArchiveError> {
        if server
            .password
            .as_deref()
            .is_some_and(|password| !password.is_empty())
        {
            return Err(ArchiveError::caused_by(
                "a MariaDB archive's password is said by a login plugin's presenter, and \
                 the archive is handed none",
            ));
        }
        let logon = Logon {
            user: &server.user,
            database: &server.database,
            authentication: &NoSecret,
            guard: None,
        };
        Client::connect(&server.address, &logon, server.timeout).map_err(ArchiveError::caused_by)
    }

    fn select(client: &mut Client, sql: &str) -> Result<Vec<Row>, ArchiveError> {
        Ok(client.query(sql).map_err(ArchiveError::caused_by)?.rows)
    }

    /// The INSERT answers a count, so the id is asked for after it.
    fn insert(client: &mut Client, sql: &str) -> Result<Option<String>, ArchiveError> {
        client.execute(sql).map_err(ArchiveError::caused_by)?;
        Ok(first_cell(Self::select(client, LAST_INSERT_ID)?))
    }

    fn close(client: Client) -> Result<(), ArchiveError> {
        client.close().map_err(ArchiveError::caused_by)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use archive::fixture::{item, secs};
    use archive::sql::{SqlArchive, insert_sql, item_from_row, select_sql};
    use archive::{ArchiveItem, ArchiveReceipt, ArchiveStore, metadata};
    use mariadb::fixture::{Account, CLEAR};
    use mariadb::{Answer, Event, Expecting, Session};
    use std::net::TcpListener;
    use std::thread::JoinHandle;

    /// A far end that serves `connections` clients in turn, admitting
    /// `xmip`, an account without a password: any INSERT is completed, the id
    /// question is answered with 41, any other SELECT with the canned row for
    /// `held`, and every statement is reported back.
    fn far_end(held: &ArchiveItem, connections: usize) -> (String, JoinHandle<Vec<Event>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        let row = [
            Some(held.data_type.clone()),
            Some(held.identifier.clone()),
            Some(MARIADB.quote_bytes(&held.bytes)),
            Some(metadata::encode(&held.metadata)),
        ];
        let handle = std::thread::spawn(move || {
            let mut events = Vec::new();
            for _ in 0..connections {
                let (stream, _) = listener.accept().expect("accept");
                stream.set_read_timeout(Some(secs(2))).expect("timeout");
                let account = Account {
                    user: "xmip",
                    password: "",
                    offered: &[CLEAR],
                };
                let expected = Expecting::new(&account);
                let Ok(session) = Session::accept(stream, &expected) else {
                    continue;
                };
                let canned = [
                    row[0].as_deref(),
                    row[1].as_deref(),
                    row[2].as_deref(),
                    row[3].as_deref(),
                ];
                let rows: [&[Option<&str>]; 1] = [&canned];
                let mut session = session
                    .with_table(&["data_type", "identifier", "bytes", "metadata"], &rows)
                    .answering(|sql| {
                        if sql.starts_with("INSERT") {
                            Some(Answer::Complete(1))
                        } else if sql == LAST_INSERT_ID {
                            Some(Answer::Rows {
                                columns: vec!["LAST_INSERT_ID()".to_string()],
                                rows: vec![vec![Some("41".to_string())]],
                            })
                        } else {
                            None
                        }
                    });
                while let Some(event) = session.next_event().expect("event") {
                    events.push(event);
                }
            }
            events
        });
        (address, handle)
    }

    fn quoted() -> ArchiveItem {
        ArchiveItem {
            data_type: "json".to_string(),
            identifier: "it's #1".to_string(),
            bytes: vec![0x7b, 0xff],
            metadata: vec![("source".to_string(), "system-test".to_string())],
        }
    }

    #[test]
    fn the_insert_names_the_five_columns_and_the_select_spells_the_bytes() {
        let sql = insert_sql::<MariaDb>("audit.archive", &quoted(), "2026-09-09 12:00:00");
        assert!(sql.starts_with(
            "INSERT INTO `audit`.`archive` \
             (data_type, identifier, bytes, metadata, archived_at) VALUES ('json', 'it''s #1', \
             X'7bff', "
        ));
        assert!(sql.ends_with("'2026-09-09 12:00:00')"), "{sql}");
        assert_eq!(
            select_sql::<MariaDb>("Archive", 41),
            "SELECT data_type, identifier, CONCAT('0x', HEX(bytes)), metadata \
             FROM `Archive` WHERE id = 41"
        );
    }

    #[test]
    fn a_row_in_the_bytes_form_is_the_item_again_and_text_is_refused() {
        let original = quoted();
        let hex = vec![
            Some("json".to_string()),
            Some("it's #1".to_string()),
            Some("0x7BFF".to_string()),
            Some(metadata::encode(&original.metadata)),
        ];
        assert_eq!(
            item_from_row::<MariaDb>(hex, "here").expect("row"),
            original
        );
        let text = vec![
            Some("json".to_string()),
            Some("it's #1".to_string()),
            Some("plain".to_string()),
            Some(String::new()),
        ];
        let refused = item_from_row::<MariaDb>(text, "here").expect_err("not bytes");
        assert!(
            refused.message.contains("binary form"),
            "{}",
            refused.message
        );
    }

    #[test]
    fn an_archived_item_is_one_insert_and_its_receipt_names_the_row() {
        let original = item("json#1");
        let (address, far_end) = far_end(&original, 1);
        let store = SqlArchive::<MariaDb>::new(address.clone(), "orders", "xmip")
            .with_table("audit.archive")
            .timing_out_after(secs(2));
        let receipt = store.archive(original).expect("archive");
        assert_eq!(
            receipt.location,
            format!("mariadb://{address}/orders/audit.archive?id=41")
        );
        assert_eq!(receipt.checksum, None);
        let events = far_end.join().expect("thread");
        assert_eq!(events.len(), 2, "the insert, the id, then the client quit");
        let Event::Executed(sql) = &events[0] else {
            panic!("an INSERT is answered by the closure: {:?}", events[0]);
        };
        assert!(sql.starts_with("INSERT INTO `audit`.`archive` (data_type, identifier, "));
        assert!(sql.contains("VALUES ('json', 'json#1', X'7b226b657074223a747275657d', "));
        assert!(sql.contains("'source\u{1f}system-test', '20"));
        let stamp = &sql[sql.len() - 22..];
        assert!(stamp.starts_with("'20") && stamp.ends_with("')"), "{sql}");
        assert_eq!(&stamp[11..12], " ", "a DATETIME literal, not RFC 3339");
        assert_eq!(events[1], Event::Executed(LAST_INSERT_ID.to_string()));
    }

    #[test]
    fn the_row_restores_the_item_over_a_second_connection() {
        let original = item("json#2");
        let (address, far_end) = far_end(&original, 2);
        let store = SqlArchive::<MariaDb>::new(address, "orders", "xmip").timing_out_after(secs(2));
        let receipt = store.archive(original.clone()).expect("archive");
        let restored = store.restore(&receipt).expect("restore");
        assert_eq!(restored, original, "the row read back is the item");
        let events = far_end.join().expect("thread");
        assert_eq!(events.len(), 3);
        assert_eq!(
            events[2],
            Event::Selected(
                "SELECT data_type, identifier, CONCAT('0x', HEX(bytes)), metadata \
                 FROM `archive` WHERE id = 41"
                    .to_string()
            )
        );
    }

    /// A password is refused before anything is sent, since no presenter is
    /// handed in to say it; a user the far end does not know is refused by
    /// it.
    #[test]
    fn a_password_an_unknown_user_and_a_wrong_receipt_are_refused() {
        let (address, far_end) = far_end(&item("json#3"), 1);
        let unsaid = SqlArchive::<MariaDb>::new(address.clone(), "orders", "xmip")
            .with_password("secret")
            .timing_out_after(secs(2))
            .archive(item("json#3"))
            .expect_err("a password");
        assert!(unsaid.message.contains("handed none"), "{unsaid}");
        assert!(!unsaid.message.contains("secret"), "{unsaid}");
        let store =
            SqlArchive::<MariaDb>::new(address, "orders", "nobody").timing_out_after(secs(2));
        let refused = store.archive(item("json#3")).expect_err("an unknown user");
        assert!(refused.message.contains("1045"), "{refused}");
        far_end.join().expect("thread");
        for location in [
            "aws-s3://bucket/key",
            "mariadb://host/orders/archive",
            "mariadb://host/orders/archive?id=x",
            "mariadb://host/orders?id=1",
        ] {
            let receipt = ArchiveReceipt {
                location: location.to_string(),
                checksum: None,
            };
            let failure = store.restore(&receipt).expect_err(location);
            assert!(failure.message.contains("is not mariadb://"), "{failure}");
        }
    }
}
