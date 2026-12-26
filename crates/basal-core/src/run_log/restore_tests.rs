use super::*;

#[derive(Debug, Clone, Copy)]
enum RecoveryCase {
    Absent,
    Foreign,
    Older,
    Newer,
    ReservedSpare,
    MidGc,
    BrokenLink,
    MissingSealed,
    CorruptSealed,
    TornBelowKnown,
}

#[derive(Debug, Clone, Copy)]
enum Expected {
    ReinitializeOnce,
    RecoverNormally,
    OperatorDiagnostic(&'static str),
}

#[test]
fn verification_matrix_restore_and_recovery_outcomes() {
    use RecoveryCase::*;
    let cases = [
        (Absent, Expected::ReinitializeOnce),
        (Foreign, Expected::ReinitializeOnce),
        (Older, Expected::ReinitializeOnce),
        (Newer, Expected::ReinitializeOnce),
        (ReservedSpare, Expected::RecoverNormally),
        (MidGc, Expected::RecoverNormally),
        (
            BrokenLink,
            Expected::OperatorDiagnostic("broken Link chain"),
        ),
        (
            MissingSealed,
            Expected::OperatorDiagnostic("registered sealed segment missing"),
        ),
        (
            CorruptSealed,
            Expected::OperatorDiagnostic("torn tail below durable end or in sealed segment"),
        ),
        (
            TornBelowKnown,
            Expected::OperatorDiagnostic("torn tail below durable end or in sealed segment"),
        ),
    ];
    for (case, expected) in cases {
        let f = prepared();
        match case {
            Absent => fs::remove_dir_all(f.config(Arc::new(NoHooks)).directory).unwrap(),
            Foreign => {
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .open(f.scratch.file(0))
                    .unwrap();
                Header::write(
                    &mut file,
                    Identity {
                        store_id: [99; 16],
                        log_epoch: 3,
                    },
                    f.store.lease_epoch(),
                    0,
                )
                .unwrap();
                file.sync_all().unwrap();
            }
            Older => fs::OpenOptions::new()
                .write(true)
                .open(f.scratch.file(0))
                .unwrap()
                .set_len(HEADER_LEN)
                .unwrap(),
            Newer => {
                fs::copy(f.scratch.file(1), f.scratch.file(9)).unwrap();
            }
            ReservedSpare => {
                fs::remove_file(f.scratch.file(1)).unwrap();
            }
            MidGc => {
                let cut = Cut::new();
                let (log, _) =
                    RunLog::<RunFact>::open(f.config(cut.clone()), f.registry.clone()).unwrap();
                log.rotate().unwrap();
                let start = log.append(vec![RunFact::live()]).unwrap();
                log.sync_through(start).unwrap();
                cut.arm(Boundary::RunLogGcCommitted);
                assert_eq!(
                    log.reclaim(BTreeMap::from([("live".into(), start)])),
                    Err(Error::Cut)
                );
                drop(log);
            }
            BrokenLink | MissingSealed | CorruptSealed => {
                let (log, _) =
                    RunLog::<RunFact>::open(f.config(Arc::new(NoHooks)), f.registry.clone())
                        .unwrap();
                log.rotate().unwrap();
                drop(log);
                match case {
                    BrokenLink => {
                        let mut file = fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(f.scratch.file(1))
                            .unwrap();
                        Header::read(&mut file).unwrap();
                        let frame = format::read_frame(&mut file).unwrap().unwrap();
                        let mut end: SegmentEnd = format::decode(&frame.payload).unwrap();
                        end.crc ^= 1;
                        file.seek(SeekFrom::Start(HEADER_LEN)).unwrap();
                        file.write_all(&format::frame(LINK, &end).unwrap()).unwrap();
                        file.sync_all().unwrap();
                    }
                    MissingSealed => fs::remove_file(f.scratch.file(0)).unwrap(),
                    CorruptSealed => fs::OpenOptions::new()
                        .write(true)
                        .open(f.scratch.file(0))
                        .unwrap()
                        .set_len(HEADER_LEN + 2)
                        .unwrap(),
                    _ => unreachable!(),
                }
            }
            TornBelowKnown => {
                let known = f.meta().log_hwm.lsn;
                fs::OpenOptions::new()
                    .write(true)
                    .open(f.scratch.file(0))
                    .unwrap()
                    .set_len(known.offset - 1)
                    .unwrap();
            }
        }
        // The doctor's read-only look must agree with what a start does.
        let found = f
            .store
            .read(|c| {
                let root = f.config(Arc::new(NoHooks)).directory;
                inspect::find_damage_in::<RunFact>(c, &root)
            })
            .unwrap();
        assert_eq!(
            found.map(|damage| damage.problem),
            match expected {
                Expected::OperatorDiagnostic(problem) => Some(problem),
                _ => None,
            },
            "{case:?}"
        );
        match expected {
            Expected::ReinitializeOnce => restore_once(&f),
            Expected::RecoverNormally => {
                let before = f.meta();
                for _ in 0..2 {
                    let (log, records) = RunLog::<RunFact>::open_restoring(
                        f.config(Arc::new(NoHooks)),
                        f.store.clone(),
                    )
                    .unwrap();
                    assert!(
                        records.records.iter().any(|r| r.record == RunFact::live()),
                        "{case:?}"
                    );
                    assert_eq!(
                        f.meta(),
                        before,
                        "{case:?}: normal recovery must not advance the epoch"
                    );
                    assert!(
                        !f.store.read(|c| sql::history_lost(c, "live")).unwrap(),
                        "{case:?}"
                    );
                    drop(log);
                }
            }
            Expected::OperatorDiagnostic(diagnostic) => {
                let before = f.meta();
                for _ in 0..2 {
                    let error = match RunLog::<RunFact>::open_restoring(
                        f.config(Arc::new(NoHooks)),
                        f.store.clone(),
                    ) {
                        Err(error) => error,
                        Ok(_) => panic!("{case:?}: damaged log started"),
                    };
                    assert_eq!(error, Error::Corrupt(diagnostic), "{case:?}");
                    assert!(
                        error.to_string().contains(diagnostic),
                        "{case:?}: operator must see the damage"
                    );
                    assert_eq!(f.meta(), before, "{case:?}");
                    assert!(
                        !f.store.read(|c| sql::history_lost(c, "live")).unwrap(),
                        "{case:?}"
                    );
                }
            }
        }
    }
}

fn prepared() -> Fixture {
    let f = Fixture::new();
    let log = RunLog::<RunFact>::create(f.config(Arc::new(NoHooks)), f.registry.clone()).unwrap();
    let cut = log.append(vec![RunFact::live()]).unwrap();
    log.sync_through(cut).unwrap();
    f.admit("live", cut);
    f.store
        .write(|tx| {
            sql::advance_log_hwm(
                tx,
                EpochLsn {
                    log_epoch: 3,
                    lsn: cut,
                },
            )
        })
        .unwrap();
    drop(log);
    f
}

fn restore_once(f: &Fixture) {
    let (log, records) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert!(records.records.is_empty());
    let first = f.store.read(sql::meta).unwrap();
    assert_eq!(first.log_epoch, 4);
    assert!(first.gc_floor.first_retained > 1);
    assert!(f.store.read(|c| sql::history_lost(c, "live")).unwrap());
    assert!(!f.store.read(sql::restore_pending).unwrap());
    assert_eq!(f.store.read(|c| sql::segments(c, 4)).unwrap().len(), 2);
    drop(log);
    let (log, _) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(f.store.read(sql::meta).unwrap(), first);
    drop(log);
}

#[test]
fn absent_log_reinitializes_exactly_once() {
    let f = prepared();
    fs::remove_dir_all(&f.config(Arc::new(NoHooks)).directory).unwrap();
    restore_once(&f);
}

#[test]
fn foreign_log_reinitializes_exactly_once() {
    let f = prepared();
    let path = f.scratch.file(0);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .read(true)
        .open(path)
        .unwrap();
    Header::write(
        &mut file,
        Identity {
            store_id: [99; 16],
            log_epoch: 3,
        },
        f.store.lease_epoch(),
        0,
    )
    .unwrap();
    file.sync_all().unwrap();
    drop(file);
    restore_once(&f);
}

#[test]
fn older_log_at_valid_boundary_reinitializes_exactly_once() {
    let f = prepared();
    fs::OpenOptions::new()
        .write(true)
        .open(f.scratch.file(0))
        .unwrap()
        .set_len(HEADER_LEN)
        .unwrap();
    restore_once(&f);
}

#[test]
fn newer_log_with_unregistered_segment_reinitializes_exactly_once() {
    let f = prepared();
    fs::copy(f.scratch.file(1), f.scratch.file(9)).unwrap();
    restore_once(&f);
    assert!(f.store.read(sql::meta).unwrap().gc_floor.first_retained > 9);
}

#[test]
fn missing_final_active_segment_is_restore_but_missing_sealed_predecessor_is_damage() {
    let f = prepared();
    fs::remove_file(f.scratch.file(0)).unwrap();
    restore_once(&f);

    let f = prepared();
    let (log, _) =
        RunLog::<RunFact>::open(f.config(Arc::new(NoHooks)), f.registry.clone()).unwrap();
    log.rotate().unwrap();
    drop(log);
    fs::remove_file(f.scratch.file(0)).unwrap();
    assert!(matches!(
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()),
        Err(Error::Corrupt("registered sealed segment missing"))
    ));
    assert_eq!(f.store.read(sql::meta).unwrap().log_epoch, 3);
    assert!(!f.store.read(|c| sql::history_lost(c, "live")).unwrap());
}

#[test]
fn damage_inside_durable_log_is_not_restore() {
    let f = prepared();
    let path = f.scratch.file(0);
    let mut bytes = fs::read(&path).unwrap();
    bytes[HEADER_LEN as usize + 5] ^= 0x40;
    fs::write(path, bytes).unwrap();
    assert!(matches!(
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()),
        Err(Error::Corrupt(_))
    ));
    assert_eq!(f.store.read(sql::meta).unwrap().log_epoch, 3);
}

fn fact(run_id: &str) -> RunFact {
    RunFact {
        run_id: run_id.into(),
        facts: Facts::committed(),
    }
}

#[test]
fn recovery_hands_over_only_the_records_of_live_runs() {
    const SEGMENTS: usize = 16;
    let f = Fixture::new();
    let log = RunLog::<RunFact>::create(f.config(Arc::new(NoHooks)), f.registry.clone()).unwrap();
    // A run starts at its admission, so its records from before don't count.
    log.append(vec![fact("ended"), fact("live")]).unwrap();
    let admitted = log.append(vec![fact("live")]).unwrap();
    f.admit("live", admitted);
    f.admit("lost", admitted);
    f.store
        .write(|tx| {
            tx.execute(
                "UPDATE live_runs SET history_lost=1 WHERE run_id='lost'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let mut last = admitted;
    for _ in 0..SEGMENTS {
        let mut records = vec![fact("ended"); 20];
        records.extend([fact("lost"), fact("live")]);
        last = log.append(records).unwrap();
        log.rotate().unwrap();
    }
    drop(log);

    let (log, all) =
        RunLog::<RunFact>::open(f.config(Arc::new(NoHooks)), f.registry.clone()).unwrap();
    drop(log);
    let (log, kept) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(kept.end, all.end);
    assert_eq!(all.records.len(), 3 + SEGMENTS * 22);
    assert_eq!(kept.records.len(), 1 + SEGMENTS);
    let positions = |recovered: Recovered<RunFact>| -> Vec<_> {
        recovered
            .records
            .into_iter()
            .map(|r| (r.lsn, r.record))
            .collect()
    };
    let mut needed = positions(all);
    needed.retain(|(lsn, record)| record.run_id == "live" && *lsn >= admitted);
    assert_eq!(positions(kept), needed);

    // The log still knows the ended run, whose end nothing in the store proves.
    assert_eq!(
        log.reclaim(BTreeMap::from([("live".into(), last)]))
            .unwrap(),
        0
    );
    drop(log);

    // It also still reads every record: this one belongs to the ended run.
    let path = f.scratch.file(0);
    let mut bytes = fs::read(&path).unwrap();
    bytes[HEADER_LEN as usize + 12] ^= 0x40;
    fs::write(path, bytes).unwrap();
    assert!(matches!(
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()),
        Err(Error::Corrupt(_))
    ));
}

#[test]
fn every_restore_boundary_resumes_once_including_both_sides_of_marker_clear() {
    let declared: std::collections::BTreeSet<_> = include_str!("../hooks.rs")
        .split("pub enum Boundary {")
        .nth(1)
        .unwrap()
        .split("\n}")
        .next()
        .unwrap()
        .lines()
        .map(str::trim)
        .filter(|s| s.starts_with("Restore"))
        .map(|s| s.trim_end_matches(',').to_owned())
        .collect();
    assert_eq!(
        declared,
        Boundary::RESTORE.iter().map(|b| format!("{b:?}")).collect()
    );
    for boundary in Boundary::RESTORE {
        crash_case(boundary);
    }
}

pub(crate) fn crash_case(boundary: Boundary) {
    let f = prepared();
    fs::remove_dir_all(&f.config(Arc::new(NoHooks)).directory).unwrap();
    let hooks = Cut::new();
    hooks.arm(boundary.clone());
    assert!(
        matches!(
            RunLog::<RunFact>::open_restoring(f.config(hooks), f.store.clone()),
            Err(Error::Cut)
        ),
        "{boundary:?}"
    );
    assert_eq!(
        f.store.read(sql::restore_pending).unwrap(),
        boundary != Boundary::RestoreFinished
    );
    let mut config = f.config(Arc::new(NoHooks));
    let Fixture {
        scratch,
        store,
        registry,
    } = f;
    drop(registry);
    drop(store);
    let store = Arc::new(Store::open(scratch.0.join("store.db"), Durability::default()).unwrap());
    config.lease_epoch = store.lease_epoch();
    let (log, _) = RunLog::<RunFact>::open_restoring(config.clone(), store.clone()).unwrap();
    let meta = store.read(sql::meta).unwrap();
    assert_eq!(meta.log_epoch, 4, "{boundary:?}");
    assert!(!store.read(sql::restore_pending).unwrap());
    assert!(store.read(|c| sql::history_lost(c, "live")).unwrap());
    drop(log);
    let (log, _) = RunLog::<RunFact>::open_restoring(config, store.clone()).unwrap();
    assert_eq!(store.read(sql::meta).unwrap(), meta);
    drop(log);
}

#[test]
fn restore_advances_past_observed_run_ids_and_all_sqlite_segment_sequences() {
    let f = prepared();
    let (log, _) =
        RunLog::<RunFact>::open(f.config(Arc::new(NoHooks)), f.registry.clone()).unwrap();
    let cut = log
        .append(vec![RunFact {
            run_id: "run-store-700-0123456789abcdef".into(),
            facts: Facts::committed(),
        }])
        .unwrap();
    log.sync_through(cut).unwrap();
    drop(log);
    f.store
        .write(|tx| {
            sql::reserve_segment(tx, 2, 800)?;
            Ok(())
        })
        .unwrap();
    fs::copy(f.scratch.file(1), f.scratch.file(900)).unwrap();
    let (log, _) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(
        f.store
            .read(|c| Ok(
                c.query_row("SELECT value FROM meta WHERE key='next_run'", [], |r| {
                    r.get::<_, String>(0)
                })?
            ))
            .unwrap(),
        "701"
    );
    assert_eq!(
        f.store.read(sql::meta).unwrap().gc_floor.first_retained,
        901
    );
    drop(log);
}

#[test]
fn missing_reserved_spare_and_unregistered_predecessor_below_floor_are_normal_recovery() {
    let f = prepared();
    fs::remove_file(f.scratch.file(1)).unwrap();
    let (log, _) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(f.store.read(sql::meta).unwrap().log_epoch, 3);
    assert!(!f.store.read(|c| sql::history_lost(c, "live")).unwrap());
    drop(log);

    let f = Fixture::new();
    let log = RunLog::<RunFact>::create(f.config(Arc::new(NoHooks)), f.registry.clone()).unwrap();
    log.rotate().unwrap();
    assert_eq!(log.reclaim(BTreeMap::new()).unwrap(), 1);
    assert!(!f.scratch.file(0).exists());
    drop(log);
    let (log, _) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(f.store.read(sql::meta).unwrap().log_epoch, 3);
    drop(log);
}

#[test]
fn known_position_beyond_the_old_spare_is_restore_not_silent_repair() {
    for known in [
        Lsn {
            sequence: 9,
            offset: HEADER_LEN + 10,
        },
        Lsn {
            sequence: 1,
            offset: HEADER_LEN + 10,
        },
    ] {
        let f = prepared();
        f.store
            .write(|tx| {
                sql::advance_log_hwm(
                    tx,
                    EpochLsn {
                        log_epoch: 3,
                        lsn: known,
                    },
                )
            })
            .unwrap();
        restore_once(&f);
        assert!(f.store.read(sql::meta).unwrap().gc_floor.first_retained > known.sequence);
    }
}

#[test]
fn header_only_spare_with_known_position_inside_active_prefix_is_not_restore() {
    let f = prepared();
    assert_eq!(fs::metadata(f.scratch.file(1)).unwrap().len(), HEADER_LEN);
    let (log, _) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(f.store.read(sql::meta).unwrap().log_epoch, 3);
    assert!(!f.store.read(sql::restore_pending).unwrap());
    assert!(!f.store.read(|c| sql::history_lost(c, "live")).unwrap());
    drop(log);
}

#[test]
fn foreign_epoch_directory_reinitializes_exactly_once_even_if_old_epoch_remains() {
    let f = prepared();
    let root = f.config(Arc::new(NoHooks)).directory;
    fs::create_dir(root.join("e4")).unwrap();
    fs::copy(f.scratch.file(1), root.join("e4/0000000000000030.seg")).unwrap();
    restore_once(&f);
    assert!(f.store.read(sql::meta).unwrap().gc_floor.first_retained > 0x30);
}

fn upcoming(store: &Store) -> i64 {
    store.read(crate::run_admission::upcoming_sequence).unwrap()
}

fn append(f: &Fixture, records: Vec<RunFact>) {
    let (log, _) =
        RunLog::<RunFact>::open(f.config(Arc::new(NoHooks)), f.registry.clone()).unwrap();
    let end = log.append(records).unwrap();
    log.sync_through(end).unwrap();
}

#[test]
fn an_older_database_beside_an_unrotated_log_reinitializes_exactly_once() {
    let f = prepared();
    let backup = f.scratch.0.join("backup.db");
    f.store
        .read(|c| {
            c.execute("VACUUM INTO ?1", [backup.to_str().unwrap()])?;
            Ok(())
        })
        .unwrap();
    let given = upcoming(&f.store);
    let (newer, _) = f
        .store
        .write(|tx| crate::run_admission::next_run_id(tx, f.store.store_id()))
        .unwrap();
    append(&f, vec![fact(&newer)]);

    // The store that gave out the number opens this log as usual, even though
    // it has neither a row nor an end for the run.
    let (log, _) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(f.meta().log_epoch, 3);
    drop(log);

    let mut config = f.config(Arc::new(NoHooks));
    let Fixture {
        scratch,
        store,
        registry,
    } = f;
    drop(registry);
    drop(store);
    for suffix in ["-wal", "-shm"] {
        let _ = fs::remove_file(scratch.0.join(format!("store.db{suffix}")));
    }
    let path = scratch.0.join("store.db");
    fs::remove_file(&path).unwrap();
    fs::rename(&backup, &path).unwrap();
    let store = Arc::new(Store::open(&path, Durability::default()).unwrap());
    config.lease_epoch = store.lease_epoch();
    assert_eq!(upcoming(&store), given);

    let (log, recovered) =
        RunLog::<RunFact>::open_restoring(config.clone(), store.clone()).unwrap();
    assert!(recovered.records.is_empty());
    let meta = store.read(sql::meta).unwrap();
    assert_eq!(meta.log_epoch, 4);
    assert!(store.read(|c| sql::history_lost(c, "live")).unwrap());
    assert_eq!(upcoming(&store), given + 1);
    drop(log);
    let (log, _) = RunLog::<RunFact>::open_restoring(config, store.clone()).unwrap();
    assert_eq!(store.read(sql::meta).unwrap(), meta);
    drop(log);
}

#[test]
fn unknown_runs_whose_number_proves_nothing_are_not_a_restore() {
    let f = prepared();
    let id = f.store.store_id().to_owned();
    f.store
        .write(|tx| {
            tx.execute(
                "INSERT INTO meta(key,value) VALUES('next_run','7')
                 ON CONFLICT(key) DO UPDATE SET value='7'",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    append(
        &f,
        vec![
            fact(&format!("run-{id}-6-0123456789abcdef")),
            // An ID from before the random part, and one of another store.
            fact(&format!("run-{id}-900")),
            fact("run-fedcba9876543210-900-0123456789abcdef"),
        ],
    );
    let before = f.meta();
    let (log, _) =
        RunLog::<RunFact>::open_restoring(f.config(Arc::new(NoHooks)), f.store.clone()).unwrap();
    assert_eq!(f.meta(), before);
    assert!(!f.store.read(|c| sql::history_lost(c, "live")).unwrap());
    drop(log);

    // The first number this store has yet to give out is proof.
    append(&f, vec![fact(&format!("run-{id}-7-0123456789abcdef"))]);
    restore_once(&f);
    assert!(upcoming(&f.store) > 7);
}
