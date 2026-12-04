//! Which `record` rows the rewrite drops (INF-137).
//!
//! A row is dropped only when the `AppView` can rebuild it in full from the
//! like, repost, follow or block table. That takes all of:
//!
//! 1. its collection is one of those four, read from the URI
//!    (`at://<did>/<collection>/<rkey>`, exactly three parts);
//! 2. no takedown and no tags;
//! 3. its JSON is exactly the standard shape: `$type` equal to the
//!    collection, only the keys `$type`, `subject`, `createdAt` and `via`,
//!    `createdAt` a string, the subject plain (a `{uri, cid}` pair of strings
//!    for likes and reposts, a string for follows and blocks) and `via`, if
//!    present, a `{uri, cid}` pair of strings on a like, repost or follow;
//!    and no `\u0000` in any key or string (Postgres `jsonb` can't hold
//!    one, so a check in SQL can't read the row);
//! 4. its own table has a row with the same URI **and the same CID**. The
//!    indexer updates `record` in place but never the own tables (their
//!    inserts are `ON CONFLICT DO NOTHING`), so an updated record can be
//!    newer in `record` than in its own table; then the copy in `record`
//!    holds something the own table doesn't, and it stays.
//!
//! [`shape`] checks 1 to 3, the copy checks 4 in the same snapshot. Everything else is kept. A
//! `via` is returned with the verdict so that it can be saved into the side
//! table before the row goes.

use serde_json::{Map, Value};

/// The four record types whose own tables hold everything in their copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    Like,
    Repost,
    Follow,
    Block,
}

impl Kind {
    pub const ALL: [Self; 4] = [Self::Like, Self::Repost, Self::Follow, Self::Block];

    #[must_use]
    pub fn from_collection(collection: &str) -> Option<Self> {
        match collection {
            "app.bsky.feed.like" => Some(Self::Like),
            "app.bsky.feed.repost" => Some(Self::Repost),
            "app.bsky.graph.follow" => Some(Self::Follow),
            "app.bsky.graph.block" => Some(Self::Block),
            _ => None,
        }
    }

    #[must_use]
    pub const fn collection(self) -> &'static str {
        match self {
            Self::Like => "app.bsky.feed.like",
            Self::Repost => "app.bsky.feed.repost",
            Self::Follow => "app.bsky.graph.follow",
            Self::Block => "app.bsky.graph.block",
        }
    }

    /// The table that holds this type, keyed by `uri`.
    #[must_use]
    pub const fn own_table(self) -> &'static str {
        match self {
            Self::Like => "like",
            Self::Repost => "repost",
            Self::Follow => "follow",
            Self::Block => "actor_block",
        }
    }

    /// Short name, as stored in the side table and printed in counts.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Like => "like",
            Self::Repost => "repost",
            Self::Follow => "follow",
            Self::Block => "block",
        }
    }

    /// Whether the own table has `via` and `viaCid` columns.
    const fn has_via(self) -> bool {
        !matches!(self, Self::Block)
    }

    /// Whether the subject is a `{uri, cid}` reference (else a DID string).
    const fn subject_is_ref(self) -> bool {
        matches!(self, Self::Like | Self::Repost)
    }
}

/// Why a row of one of the four types stays in `record`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Keep {
    /// Not one of the four types (posts, profiles, lists, …), or a URI that
    /// doesn't have exactly the three parts.
    OtherCollection,
    /// A takedown or tags on the row.
    TakedownOrTags,
    /// The JSON doesn't parse, isn't an object, or has a `\u0000` in a key
    /// or string.
    NotJson,
    /// `$type` missing or not equal to the collection.
    WrongType,
    /// A top-level key other than `$type`, `subject`, `createdAt`, `via`.
    ExtraField,
    /// `createdAt` missing or not a string.
    CreatedAt,
    /// The subject is missing or not the plain shape (for example a
    /// reference with an extra `$type`).
    Subject,
    /// `via` on a block, or a `via` that isn't exactly `{uri, cid}`.
    Via,
    /// Its own table has no row with this URI.
    NoOwnRow,
    /// Its own table has the URI with another CID (another version).
    CidDiffers,
}

impl Keep {
    pub const ALL: [Self; 10] = [
        Self::OtherCollection,
        Self::TakedownOrTags,
        Self::NotJson,
        Self::WrongType,
        Self::ExtraField,
        Self::CreatedAt,
        Self::Subject,
        Self::Via,
        Self::NoOwnRow,
        Self::CidDiffers,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::OtherCollection => "other_collection",
            Self::TakedownOrTags => "takedown_or_tags",
            Self::NotJson => "not_json",
            Self::WrongType => "wrong_type",
            Self::ExtraField => "extra_field",
            Self::CreatedAt => "created_at",
            Self::Subject => "subject",
            Self::Via => "via",
            Self::NoOwnRow => "no_own_row",
            Self::CidDiffers => "cid_differs",
        }
    }
}

/// A `via` reference saved into the side table before its row is dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Via {
    pub uri: String,
    pub cid: String,
}

/// A row that has the standard shape: dropped if its own table has the URI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub kind: Kind,
    pub via: Option<Via>,
}

/// The collection of a record URI, if it has exactly the three parts
/// `at://<did>/<collection>/<rkey>`, none empty.
#[must_use]
pub fn collection_of(uri: &str) -> Option<&str> {
    let rest = uri.strip_prefix("at://")?;
    let mut parts = rest.split('/');
    let did = parts.next()?;
    let collection = parts.next()?;
    let rkey = parts.next()?;
    if parts.next().is_some() || did.is_empty() || collection.is_empty() || rkey.is_empty() {
        return None;
    }
    Some(collection)
}

/// The kind of a URI, if it is one of the four types. Rows the rewrite may
/// drop are exactly those with a kind.
#[must_use]
pub fn kind_of(uri: &str) -> Option<Kind> {
    collection_of(uri).and_then(Kind::from_collection)
}

/// Checks rules 1 to 3. `Ok` means the row is dropped if its own table has
/// the URI; `Err` says why it stays.
pub fn shape(uri: &str, json: &str, has_takedown: bool, has_tags: bool) -> Result<Candidate, Keep> {
    let kind = kind_of(uri).ok_or(Keep::OtherCollection)?;
    if has_takedown || has_tags {
        return Err(Keep::TakedownOrTags);
    }
    let value: Value = serde_json::from_str(json).map_err(|_| Keep::NotJson)?;
    let Value::Object(obj) = value else {
        return Err(Keep::NotJson);
    };
    if obj.iter().any(|(k, v)| k.contains('\0') || has_nul(v)) {
        return Err(Keep::NotJson);
    }
    if obj.get("$type").and_then(Value::as_str) != Some(kind.collection()) {
        return Err(Keep::WrongType);
    }
    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "$type" | "subject" | "createdAt" | "via"))
    {
        return Err(Keep::ExtraField);
    }
    if !obj.get("createdAt").is_some_and(Value::is_string) {
        return Err(Keep::CreatedAt);
    }
    let subject_ok = match obj.get("subject") {
        Some(Value::Object(s)) if kind.subject_is_ref() => strong_ref(s).is_some(),
        Some(Value::String(_)) => !kind.subject_is_ref(),
        _ => false,
    };
    if !subject_ok {
        return Err(Keep::Subject);
    }
    let via = match obj.get("via") {
        None => None,
        Some(Value::Object(v)) if kind.has_via() => Some(strong_ref(v).ok_or(Keep::Via)?),
        Some(_) => return Err(Keep::Via),
    };
    Ok(Candidate { kind, via })
}

/// A `\u0000` anywhere in a key or string.
fn has_nul(v: &Value) -> bool {
    match v {
        Value::String(s) => s.contains('\0'),
        Value::Array(a) => a.iter().any(has_nul),
        Value::Object(o) => o.iter().any(|(k, v)| k.contains('\0') || has_nul(v)),
        _ => false,
    }
}

/// `{uri, cid}` with both strings and no other key.
fn strong_ref(obj: &Map<String, Value>) -> Option<Via> {
    if obj.len() != 2 {
        return None;
    }
    Some(Via {
        uri: obj.get("uri")?.as_str()?.to_owned(),
        cid: obj.get("cid")?.as_str()?.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIKE: &str = "at://did:plc:abc/app.bsky.feed.like/3k2";
    const REPOST: &str = "at://did:plc:abc/app.bsky.feed.repost/3k2";
    const FOLLOW: &str = "at://did:plc:abc/app.bsky.graph.follow/3k2";
    const BLOCK: &str = "at://did:plc:abc/app.bsky.graph.block/3k2";
    const SUBJECT: &str = r#"{"uri":"at://did:plc:x/app.bsky.feed.post/1","cid":"bafyx"}"#;
    const VIA: &str = r#"{"uri":"at://did:plc:y/app.bsky.feed.repost/2","cid":"bafyy"}"#;

    fn like_json(extra: &str) -> String {
        format!(
            r#"{{"$type":"app.bsky.feed.like","subject":{SUBJECT},"createdAt":"2024-01-01T00:00:00.000Z"{extra}}}"#
        )
    }

    fn follow_json(collection: &str, extra: &str) -> String {
        format!(
            r#"{{"$type":"{collection}","subject":"did:plc:x","createdAt":"2024-01-01T00:00:00.000Z"{extra}}}"#
        )
    }

    #[test]
    fn standard_rows_are_candidates() {
        assert_eq!(
            shape(LIKE, &like_json(""), false, false),
            Ok(Candidate {
                kind: Kind::Like,
                via: None
            })
        );
        let repost = like_json("").replace("app.bsky.feed.like", "app.bsky.feed.repost");
        assert_eq!(
            shape(REPOST, &repost, false, false),
            Ok(Candidate {
                kind: Kind::Repost,
                via: None
            })
        );
        assert_eq!(
            shape(
                FOLLOW,
                &follow_json("app.bsky.graph.follow", ""),
                false,
                false
            ),
            Ok(Candidate {
                kind: Kind::Follow,
                via: None
            })
        );
        assert_eq!(
            shape(
                BLOCK,
                &follow_json("app.bsky.graph.block", ""),
                false,
                false
            ),
            Ok(Candidate {
                kind: Kind::Block,
                via: None
            })
        );
    }

    #[test]
    fn via_is_returned_with_the_candidate() {
        let via = Some(Via {
            uri: "at://did:plc:y/app.bsky.feed.repost/2".to_owned(),
            cid: "bafyy".to_owned(),
        });
        assert_eq!(
            shape(LIKE, &like_json(&format!(r#","via":{VIA}"#)), false, false),
            Ok(Candidate {
                kind: Kind::Like,
                via: via.clone()
            })
        );
        assert_eq!(
            shape(
                FOLLOW,
                &follow_json("app.bsky.graph.follow", &format!(r#","via":{VIA}"#)),
                false,
                false
            ),
            Ok(Candidate {
                kind: Kind::Follow,
                via
            })
        );
    }

    #[test]
    fn other_collections_and_odd_uris_stay() {
        let post = r#"{"$type":"app.bsky.feed.post","text":"hi","createdAt":"2024"}"#;
        for uri in [
            "at://did:plc:abc/app.bsky.feed.post/3k2",
            "at://did:plc:abc/app.bsky.feed.like",
            "at://did:plc:abc/app.bsky.feed.like/",
            "at://did:plc:abc/app.bsky.feed.like/3k2/extra",
            "at:///app.bsky.feed.like/3k2",
            "did:plc:abc/app.bsky.feed.like/3k2",
            "at://did:plc:abc/app.bsky.feed.likes/3k2",
            "at://did:plc:abc/APP.BSKY.FEED.LIKE/3k2",
        ] {
            assert_eq!(
                shape(uri, &like_json(""), false, false),
                Err(Keep::OtherCollection),
                "{uri}"
            );
            assert_eq!(
                shape(uri, post, false, false),
                Err(Keep::OtherCollection),
                "{uri}"
            );
        }
    }

    #[test]
    fn takedowns_and_tags_stay() {
        assert_eq!(
            shape(LIKE, &like_json(""), true, false),
            Err(Keep::TakedownOrTags)
        );
        assert_eq!(
            shape(LIKE, &like_json(""), false, true),
            Err(Keep::TakedownOrTags)
        );
    }

    #[test]
    fn json_that_is_not_an_object_stays() {
        for json in [
            "",
            "not json",
            "[]",
            "null",
            "\"x\"",
            "{",
            r#"{"$type":"app.bsky.feed.like""#,
        ] {
            assert_eq!(
                shape(LIKE, json, false, false),
                Err(Keep::NotJson),
                "{json}"
            );
        }
    }

    #[test]
    fn a_nul_character_stays() {
        for (from, to) in [
            ("2024-01-01T", "2024-01-01\\u0000T"),
            ("bafyx", "bafy\\u0000x"),
            (r#""createdAt""#, r#""\u0000createdAt""#),
        ] {
            let json = like_json("").replace(from, to);
            assert_ne!(json, like_json(""), "{from}");
            assert_eq!(
                shape(LIKE, &json, false, false),
                Err(Keep::NotJson),
                "{json}"
            );
        }
        let json = like_json(r#","via":{"uri":"at://x\u0000","cid":"b"}"#);
        assert_eq!(shape(LIKE, &json, false, false), Err(Keep::NotJson));
    }

    #[test]
    fn a_type_other_than_the_collection_stays() {
        let wrong = like_json("").replace(r#""$type":"app.bsky.feed.like","#, "");
        assert_eq!(shape(LIKE, &wrong, false, false), Err(Keep::WrongType));
        let wrong = like_json("").replace("app.bsky.feed.like", "app.bsky.feed.repost");
        assert_eq!(shape(LIKE, &wrong, false, false), Err(Keep::WrongType));
        let wrong = like_json("").replace(r#""app.bsky.feed.like""#, "1");
        assert_eq!(shape(LIKE, &wrong, false, false), Err(Keep::WrongType));
    }

    #[test]
    fn extra_fields_stay() {
        for extra in [
            r#","text":"hi""#,
            r#","facets":[]"#,
            r#","type":"x""#,
            r#","$foo":1"#,
        ] {
            assert_eq!(
                shape(LIKE, &like_json(extra), false, false),
                Err(Keep::ExtraField),
                "{extra}"
            );
        }
        assert_eq!(
            shape(
                FOLLOW,
                &follow_json("app.bsky.graph.follow", r#","type":"x""#),
                false,
                false
            ),
            Err(Keep::ExtraField)
        );
    }

    #[test]
    fn created_at_must_be_a_string() {
        let missing = like_json("").replace(r#","createdAt":"2024-01-01T00:00:00.000Z""#, "");
        assert_eq!(shape(LIKE, &missing, false, false), Err(Keep::CreatedAt));
        let number = like_json("").replace(r#""2024-01-01T00:00:00.000Z""#, "5");
        assert_eq!(shape(LIKE, &number, false, false), Err(Keep::CreatedAt));
        let null = like_json("").replace(r#""2024-01-01T00:00:00.000Z""#, "null");
        assert_eq!(shape(LIKE, &null, false, false), Err(Keep::CreatedAt));
    }

    #[test]
    fn subjects_must_be_plain() {
        for subject in [
            r#"{"$type":"com.atproto.repo.strongRef","uri":"at://x","cid":"b"}"#,
            r#"{"uri":"at://x"}"#,
            r#"{"uri":"at://x","cid":1}"#,
            r#"{"uri":"at://x","cd":"b"}"#,
            r#""did:plc:x""#,
            "null",
        ] {
            let json = like_json("").replace(SUBJECT, subject);
            assert_eq!(
                shape(LIKE, &json, false, false),
                Err(Keep::Subject),
                "{subject}"
            );
        }
        let missing = like_json("").replace(&format!(r#""subject":{SUBJECT},"#), "");
        assert_eq!(shape(LIKE, &missing, false, false), Err(Keep::Subject));
        for subject in [SUBJECT, "1", "null"] {
            let json = follow_json("app.bsky.graph.follow", "").replace(r#""did:plc:x""#, subject);
            assert_eq!(
                shape(FOLLOW, &json, false, false),
                Err(Keep::Subject),
                "{subject}"
            );
            let json = follow_json("app.bsky.graph.block", "").replace(r#""did:plc:x""#, subject);
            assert_eq!(
                shape(BLOCK, &json, false, false),
                Err(Keep::Subject),
                "{subject}"
            );
        }
    }

    #[test]
    fn odd_vias_and_vias_on_blocks_stay() {
        for via in [
            r#"{"$type":"com.atproto.repo.strongRef","uri":"at://y","cid":"c"}"#,
            r#"{"uri":"at://y"}"#,
            r#"{"uri":"at://y","cid":null}"#,
            r#""at://y""#,
            "null",
        ] {
            let json = like_json(&format!(r#","via":{via}"#));
            assert_eq!(shape(LIKE, &json, false, false), Err(Keep::Via), "{via}");
        }
        let block = follow_json("app.bsky.graph.block", &format!(r#","via":{VIA}"#));
        assert_eq!(shape(BLOCK, &block, false, false), Err(Keep::Via));
    }

    #[test]
    fn key_order_and_whitespace_do_not_matter() {
        let json = format!(
            "{{ \"createdAt\" : \"2024\",\n \"via\": {VIA}, \"subject\": {SUBJECT}, \"$type\": \"app.bsky.feed.like\" }}"
        );
        assert!(shape(LIKE, &json, false, false).is_ok());
    }

    #[test]
    fn kinds_map_to_their_tables() {
        assert_eq!(
            Kind::ALL.map(Kind::own_table),
            ["like", "repost", "follow", "actor_block"]
        );
        for kind in Kind::ALL {
            assert_eq!(Kind::from_collection(kind.collection()), Some(kind));
        }
    }
}
