//! Typed write iterators (ADR-0049): the call patterns of milli,
//! index-scheduler and hannoy, written without `unsafe`.

use std::io::Write;

use zerodb_typed::byteorder::BE;
use zerodb_typed::types::{Bytes, Str, U32};
use zerodb_typed::{Database, Env, Error, MdbError, PutFlags};

mod common;
use common::{open, TempDir};

fn words(env: &Env, words: &[&str]) -> Database<Str, U32<BE>> {
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<Str, U32<BE>> = Database::create(env, &mut wtxn, Some("words")).unwrap();
    for (i, w) in words.iter().enumerate() {
        db.put(&mut wtxn, w, &(i as u32)).unwrap();
    }
    wtxn.commit().unwrap();
    db
}

fn keys(env: &Env, db: Database<Str, U32<BE>>) -> Vec<String> {
    let rtxn = env.read_txn().unwrap();
    db.iter(&rtxn)
        .unwrap()
        .map(|r| r.unwrap().0.to_owned())
        .collect()
}

/// milli `words_prefix_integer_docids`: lazily decoded values, a test on the
/// borrowed key, then a delete. The key's borrow ends at its last use, so the
/// delete needs no copy.
#[test]
fn delete_on_a_test_of_the_borrowed_key() {
    let dir = TempDir::new("rw-lazy");
    let env = open(&dir);
    let db = words(&env, &["a", "b", "c", "d", "e"]);
    let mut wtxn = env.write_txn().unwrap();
    let mut iter = db.iter_mut(&mut wtxn).unwrap().lazily_decode_data();
    while let Some((word, _)) = iter.next().transpose().unwrap() {
        if word == "b" || word == "d" || word == "e" {
            assert!(iter.del_current().unwrap());
        }
    }
    drop(iter);
    wtxn.commit().unwrap();
    assert_eq!(keys(&env, db), ["a", "c"]);
}

/// milli's indexer: delete every entry under a prefix.
#[test]
fn delete_a_whole_prefix() {
    let dir = TempDir::new("rw-prefix");
    let env = open(&dir);
    let db = words(&env, &["ca", "car", "cart", "cat", "dog", "c"]);
    let mut wtxn = env.write_txn().unwrap();
    let mut iter = db.prefix_iter_mut(&mut wtxn, "ca").unwrap();
    let mut n = 0;
    while iter.next().transpose().unwrap().is_some() {
        assert!(iter.del_current().unwrap());
        n += 1;
    }
    // The walk ended with the cursor on "dog", past the prefix: a delete
    // now must not touch it.
    assert!(!iter.del_current().unwrap());
    drop(iter);
    wtxn.commit().unwrap();
    assert_eq!(n, 4);
    assert_eq!(keys(&env, db), ["c", "dog"]);
}

/// index-scheduler `remove_task_datetime`: a reverse range, where each entry
/// is either deleted or rewritten with a smaller value.
#[test]
fn reverse_range_delete_or_rewrite() {
    let dir = TempDir::new("rw-rev");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<U32<BE>, Str> = Database::create(&env, &mut wtxn, Some("times")).unwrap();
    for i in 0..20u32 {
        db.put(&mut wtxn, &i, &"x".repeat(i as usize)).unwrap();
    }
    let mut iter = db.rev_range_mut(&mut wtxn, &(..15)).unwrap();
    let mut seen = Vec::new();
    while let Some((key, value)) = iter.next().transpose().unwrap() {
        let len = value.len();
        seen.push(key);
        if key % 2 == 0 {
            assert!(iter.del_current().unwrap());
        } else {
            // A shorter value: the entry is rewritten with another size.
            let shorter = "y".repeat(len / 2);
            assert!(iter.put_current(&key, &shorter).unwrap());
        }
    }
    drop(iter);
    assert_eq!(seen, (0..15).rev().collect::<Vec<_>>());
    wtxn.commit().unwrap();

    let rtxn = env.read_txn().unwrap();
    let left: Vec<(u32, String)> = db
        .iter(&rtxn)
        .unwrap()
        .map(|r| r.map(|(k, v)| (k, v.to_owned())).unwrap())
        .collect();
    let mut expected: Vec<(u32, String)> = (0..15)
        .filter(|k| k % 2 == 1)
        .map(|k| (k, "y".repeat(k as usize / 2)))
        .collect();
    expected.extend((15..20).map(|k| (k, "x".repeat(k as usize))));
    assert_eq!(left, expected);
}

/// milli's vector store: rewrite every value with a key copied out of the
/// item, under another value codec.
#[test]
fn rewrite_every_value_with_another_codec() {
    let dir = TempDir::new("rw-codec");
    let env = open(&dir);
    let db = words(&env, &["one", "two", "three"]);
    let mut wtxn = env.write_txn().unwrap();
    let mut iter = db.iter_mut(&mut wtxn).unwrap();
    while let Some(res) = iter.next() {
        let (word, n) = res.unwrap();
        let word = word.to_owned();
        let new = format!("{word}={n}");
        iter.put_current_with_options::<Str>(PutFlags::EMPTY, &word, &new)
            .unwrap();
    }
    drop(iter);
    let rtxn_view: Vec<(String, String)> = db
        .remap_data_type::<Str>()
        .iter(&wtxn)
        .unwrap()
        .map(|r| r.map(|(k, v)| (k.to_owned(), v.to_owned())).unwrap())
        .collect();
    assert_eq!(
        rtxn_view,
        [
            ("one".to_owned(), "one=0".to_owned()),
            ("three".to_owned(), "three=2".to_owned()),
            ("two".to_owned(), "two=1".to_owned()),
        ]
    );
    wtxn.abort();
}

/// milli's facet bulk build: APPEND through a write iterator, and the
/// `KeyExist` refusal of an out-of-order key.
#[test]
fn append_through_the_iterator() {
    let dir = TempDir::new("rw-append");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<U32<BE>, Bytes> = Database::create(&env, &mut wtxn, Some("facets")).unwrap();
    let mut iter = db.iter_mut(&mut wtxn).unwrap();
    assert!(iter.next().is_none());
    for i in 0..100u32 {
        iter.put_current_with_options::<Bytes>(PutFlags::APPEND, &i, &i.to_be_bytes())
            .unwrap();
    }
    let err = iter
        .put_current_with_options::<Bytes>(PutFlags::APPEND, &50, b"late")
        .unwrap_err();
    assert!(matches!(err, Error::Mdb(MdbError::KeyExist)), "{err:?}");
    drop(iter);
    assert_eq!(db.len(&wtxn).unwrap(), 100);
    wtxn.abort();
}

#[test]
fn reserved_put_through_the_iterator() {
    let dir = TempDir::new("rw-reserved");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<Str, Bytes> = Database::create(&env, &mut wtxn, Some("r")).unwrap();
    db.put(&mut wtxn, "k", b"old!").unwrap();
    let mut iter = db.iter_mut(&mut wtxn).unwrap();
    let (k, _) = iter.next().unwrap().unwrap();
    let k = k.to_owned();
    iter.put_current_reserved_with_flags(PutFlags::EMPTY, &k, 8, |space| {
        space.write_all(b"new")?;
        space.fill_zeroes();
        Ok(())
    })
    .unwrap();
    drop(iter);
    assert_eq!(db.get(&wtxn, "k").unwrap(), Some(&b"new\0\0\0\0\0"[..]));
    wtxn.abort();
}

/// Bounds: excluded ends, reverse prefix over an all-0xFF prefix, and a
/// range that matches nothing.
#[test]
fn bounds_are_respected() {
    let dir = TempDir::new("rw-bounds");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let db: Database<Bytes, Bytes> = Database::create(&env, &mut wtxn, Some("b")).unwrap();
    for k in [&b"a"[..], b"b", b"c", b"\xff", b"\xff\x01", b"\xff\xff"] {
        db.put(&mut wtxn, k, b"").unwrap();
    }
    let collect = |mut it: zerodb_typed::RwRange<'_, '_, Bytes, Bytes>| {
        let mut out = Vec::new();
        while let Some(r) = it.next() {
            out.push(r.unwrap().0.to_vec());
        }
        out
    };
    let lo: &[u8] = b"a";
    let hi: &[u8] = b"c";
    let r = (std::ops::Bound::Excluded(lo), std::ops::Bound::Excluded(hi));
    assert_eq!(
        collect(db.range_mut(&mut wtxn, &r).unwrap()),
        [b"b".to_vec()]
    );
    assert_eq!(
        collect(db.rev_range_mut(&mut wtxn, &r).unwrap()),
        [b"b".to_vec()]
    );
    assert_eq!(
        collect(db.rev_prefix_iter_mut(&mut wtxn, b"\xff").unwrap()),
        [b"\xff\xff".to_vec(), b"\xff\x01".to_vec(), b"\xff".to_vec()]
    );
    let past_all: &[u8] = b"\xff\xff\x00";
    let after = (
        std::ops::Bound::Included(past_all),
        std::ops::Bound::Unbounded,
    );
    assert!(collect(db.range_mut(&mut wtxn, &after).unwrap()).is_empty());
    assert_eq!(collect(db.rev_iter_mut(&mut wtxn).unwrap()).len(), 6);
    wtxn.abort();
}

/// A bounded walk tests its end in byte order, so it is refused on a
/// database ordered by a custom comparator; an unbounded walk is not.
#[test]
fn bounded_walk_refused_on_a_custom_order() {
    let dir = TempDir::new("rw-cmp");
    let env = open(&dir);
    let mut wtxn = env.write_txn().unwrap();
    let rev = zerodb::FnComparator::new("test.reverse.v1", |a: &[u8], b: &[u8]| b.cmp(a));
    let native = env
        .create_database_with_comparator(&mut wtxn, Some(b"rev"), Box::new(rev))
        .unwrap();
    let db: Database<Str, Str> = Database::from_native(native);
    db.put(&mut wtxn, "a", "1").unwrap();
    db.put(&mut wtxn, "b", "2").unwrap();
    let err = db.prefix_iter_mut(&mut wtxn, "a").err().unwrap();
    assert!(
        matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::Unsupported),
        "{err:?}"
    );
    let mut iter = db.iter_mut(&mut wtxn).unwrap();
    assert_eq!(iter.next().unwrap().unwrap().0, "b");
    drop(iter);
    wtxn.abort();
}
