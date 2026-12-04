//! Typed API over the native engine: codecs, iteration, writes (ADR-0049).

use std::io::Write;

use zerodb_typed::byteorder::BE;
use zerodb_typed::types::{Bytes, SerdeJson, Str, Unit, U32};
use zerodb_typed::{Database, Env, Error, MdbError, PutFlags, Unspecified};

mod common;
use common::{open, TempDir};

#[test]
fn put_get_with_codecs() {
    let dir = TempDir::new("codecs");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<Str, SerdeJson<Vec<u32>>> =
        Database::create(&env, &mut wtxn, Some("json")).unwrap();
    db.put(&mut wtxn, "a", &vec![1, 2, 3]).unwrap();
    // A write transaction reads through the same methods.
    assert_eq!(db.get(&wtxn, "a").unwrap(), Some(vec![1, 2, 3]));
    wtxn.commit().unwrap();

    let rtxn = env.read_txn().unwrap();
    assert_eq!(db.get(&rtxn, "a").unwrap(), Some(vec![1, 2, 3]));
    assert_eq!(db.get(&rtxn, "b").unwrap(), None);
    assert_eq!(db.len(&rtxn).unwrap(), 1);
    assert!(!db.is_empty(&rtxn).unwrap());

    let reopened = Database::<Str, SerdeJson<Vec<u32>>>::open(&env, &rtxn, Some("json"))
        .unwrap()
        .unwrap();
    assert_eq!(reopened.get(&rtxn, "a").unwrap(), Some(vec![1, 2, 3]));
    assert!(Database::<Str, Unit>::open(&env, &rtxn, Some("absent"))
        .unwrap()
        .is_none());
}

fn filled(env: &Env) -> Database<U32<BE>, Str> {
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<U32<BE>, Str> = Database::create(env, &mut wtxn, Some("nums")).unwrap();
    for i in [5u32, 1, 3, 2, 4] {
        db.put(&mut wtxn, &i, &format!("v{i}")).unwrap();
    }
    wtxn.commit().unwrap();
    db
}

#[test]
fn ranges_and_neighbours() {
    let dir = TempDir::new("ranges");
    let env = open(&dir);
    let db = filled(&env);
    let rtxn = env.read_txn().unwrap();

    let keys = |it: zerodb_typed::RoRange<'_, U32<BE>, Str>| -> Vec<u32> {
        it.map(|r| r.unwrap().0).collect()
    };
    assert_eq!(keys(db.iter(&rtxn).unwrap()), [1, 2, 3, 4, 5]);
    assert_eq!(keys(db.rev_iter(&rtxn).unwrap()), [5, 4, 3, 2, 1]);
    assert_eq!(keys(db.range(&rtxn, &(2..4)).unwrap()), [2, 3]);
    assert_eq!(keys(db.range(&rtxn, &(2..=4)).unwrap()), [2, 3, 4]);
    assert_eq!(keys(db.rev_range(&rtxn, &(2..=4)).unwrap()), [4, 3, 2]);
    assert_eq!(keys(db.range(&rtxn, &(..)).unwrap()).len(), 5);

    assert_eq!(db.first(&rtxn).unwrap(), Some((1, "v1")));
    assert_eq!(db.last(&rtxn).unwrap(), Some((5, "v5")));
    assert_eq!(db.get_greater_than(&rtxn, &3).unwrap(), Some((4, "v4")));
    assert_eq!(
        db.get_greater_than_or_equal_to(&rtxn, &3).unwrap(),
        Some((3, "v3"))
    );
    assert_eq!(db.get_lower_than(&rtxn, &3).unwrap(), Some((2, "v2")));
    assert_eq!(
        db.get_lower_than_or_equal_to(&rtxn, &3).unwrap(),
        Some((3, "v3"))
    );
    assert_eq!(db.get_lower_than(&rtxn, &1).unwrap(), None);
}

#[test]
fn prefixes_remap_and_lazy_decode() {
    let dir = TempDir::new("prefix");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<Str, Str> = Database::create(&env, &mut wtxn, Some("words")).unwrap();
    for w in ["car", "cart", "cat", "dog", "ca"] {
        db.put(&mut wtxn, w, w).unwrap();
    }
    wtxn.commit().unwrap();

    let rtxn = env.read_txn().unwrap();
    let fwd: Vec<&str> = db
        .prefix_iter(&rtxn, "car")
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(fwd, ["car", "cart"]);
    let rev: Vec<&str> = db
        .rev_prefix_iter(&rtxn, "ca")
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(rev, ["cat", "cart", "car", "ca"]);

    // Remapping the database or an iterator changes only the codecs.
    let raw = db.remap_types::<Bytes, Bytes>();
    assert_eq!(raw.get(&rtxn, b"dog").unwrap(), Some(&b"dog"[..]));
    let untyped: Database<Unspecified, Unspecified> = db.remap_types();
    let keys: Vec<&[u8]> = untyped
        .remap_types::<Bytes, Bytes>()
        .iter(&rtxn)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(keys.len(), 5);
    let lens: Vec<usize> = db
        .iter(&rtxn)
        .unwrap()
        .remap_data_type::<Bytes>()
        .map(|r| r.unwrap().1.len())
        .collect();
    assert_eq!(lens, [2, 3, 4, 3, 3]);

    // Lazy values decode on demand.
    let (k, lazy) = db
        .lazily_decode_data()
        .iter(&rtxn)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(k, "ca");
    assert_eq!(lazy.decode().unwrap(), "ca");
}

#[test]
fn writes_flags_reserved_and_ranges() {
    let dir = TempDir::new("writes");
    let env = open(&dir);
    let db = filled(&env);
    let mut wtxn = env.write_txn().unwrap();

    // APPEND refuses a key that is not past the last one.
    let err = db
        .put_with_flags(&mut wtxn, PutFlags::APPEND, &3, "x")
        .unwrap_err();
    assert!(matches!(err, Error::Mdb(MdbError::KeyExist)), "{err:?}");
    db.put_with_flags(&mut wtxn, PutFlags::APPEND, &6, "v6")
        .unwrap();

    // `put_reserved` writes in place; the unwritten tail is zero.
    let raw = db.remap_data_type::<Bytes>();
    raw.put_reserved(&mut wtxn, &7, 6, |space| {
        assert_eq!(space.size(), 6);
        space.write_all(b"abcd")?;
        assert_eq!(space.remaining(), 2);
        Ok(())
    })
    .unwrap();
    assert_eq!(raw.get(&wtxn, &7).unwrap(), Some(&b"abcd\0\0"[..]));

    // The closure's error comes back as an I/O error.
    let err = raw
        .put_reserved(&mut wtxn, &8, 2, |space| space.write_all(b"too long"))
        .unwrap_err();
    assert!(matches!(err, Error::Io(_)), "{err:?}");

    assert!(db.delete(&mut wtxn, &1).unwrap());
    assert!(!db.delete(&mut wtxn, &1).unwrap());
    assert_eq!(db.delete_range(&mut wtxn, &(2..=4)).unwrap(), 3);
    wtxn.commit().unwrap();

    let rtxn = env.read_txn().unwrap();
    let keys: Vec<u32> = db
        .remap_data_type::<Bytes>()
        .iter(&rtxn)
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(keys, [5, 6, 7, 8]);
    drop(rtxn);

    let mut wtxn = env.write_txn().unwrap();
    db.clear(&mut wtxn).unwrap();
    assert!(db.is_empty(&wtxn).unwrap());
    wtxn.commit().unwrap();
}

#[test]
fn codec_errors_are_typed() {
    let dir = TempDir::new("decode");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let raw: Database<Bytes, Bytes> = Database::create(&env, &mut wtxn, Some("raw")).unwrap();
    // Not valid UTF-8, and not four bytes.
    raw.put(&mut wtxn, b"k", &[0xff, 0xfe]).unwrap();
    let as_str = raw.remap_data_type::<Str>();
    assert!(matches!(
        as_str.get(&wtxn, b"k").unwrap_err(),
        Error::Decoding(_)
    ));
    let as_u32 = raw.remap_types::<U32<BE>, Bytes>();
    let first = as_u32.iter(&wtxn).unwrap().next().unwrap();
    assert!(matches!(first, Err(Error::Decoding(_))));
    wtxn.abort();
}

#[test]
fn nested_readers_and_send() {
    fn assert_send<T: Send>(_: &T) {}
    let dir = TempDir::new("nested");
    let env = open(&dir);
    let db = filled(&env);
    let wtxn = env.write_txn().unwrap();
    let children: Vec<_> = (0..4).map(|_| wtxn.nested_read_txn().unwrap()).collect();
    std::thread::scope(|s| {
        for child in &children {
            assert_send(child);
            s.spawn(move || assert_eq!(db.get(child, &3).unwrap(), Some("v3")));
        }
    });
    drop(children);
    wtxn.abort();
}

/// One error type for the environment, the transactions and the typed
/// databases: a consumer with a single `From<zerodb_typed::Error>` can use
/// `?` on all of them, as with heed (hannoy and milli rely on this).
#[test]
fn one_error_type_for_env_txn_and_codecs() {
    #[derive(Debug)]
    struct ConsumerError(#[allow(dead_code)] Error);
    impl From<Error> for ConsumerError {
        fn from(e: Error) -> Self {
            ConsumerError(e)
        }
    }

    fn run(env: &Env) -> Result<Option<u32>, ConsumerError> {
        let mut wtxn = env.write_txn()?;
        let db: Database<Str, U32<BE>> = Database::create(env, &mut wtxn, Some("e"))?;
        db.put(&mut wtxn, "k", &7)?;
        wtxn.commit()?;
        let rtxn = env.read_txn()?;
        Ok(db.get(&rtxn, "k")?)
    }

    let dir = TempDir::new("one-error");
    let env = open(&dir);
    assert_eq!(run(&env).unwrap(), Some(7));
    // A codec failure is a variant of the same type.
    let mut wtxn = env.write_txn().unwrap();
    let raw: Database<Bytes, Bytes> = Database::create(&env, &mut wtxn, Some("raw2")).unwrap();
    raw.put(&mut wtxn, b"k", b"\xff").unwrap();
    let err: zerodb::Error = raw.remap_data_type::<Str>().get(&wtxn, b"k").unwrap_err();
    assert!(matches!(err, zerodb::Error::Decoding(_)));
}

/// `stat` returns heed's shape: the page size comes from the transaction,
/// and `non_free_page_size` is the bytes of the used pages (design 05 N3).
#[test]
fn stat_has_heeds_shape() {
    let dir = TempDir::new("stat");
    let env = open(&dir);
    let db = filled(&env);
    let rtxn = env.read_txn().unwrap();
    let stat = db.stat(&rtxn).unwrap();
    assert_eq!(stat.page_size, env.page_size());
    assert_eq!(stat.entries, 5);
    assert_eq!(stat.depth, 1);
    assert_eq!(stat.leaf_pages, 1);
    assert_eq!(stat.non_free_page_size(), env.page_size() as usize);
}
