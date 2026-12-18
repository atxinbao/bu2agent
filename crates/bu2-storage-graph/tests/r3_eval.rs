//! R3 eval set (brief §4 / Q-R3-04 (a)): the
//! acceptance ruler for hybrid search, in the repo.
//!
//! Synthetic corpus + queries + expected chunk ids:
//! 32 queries — 10 reschedule pairs (old fact
//! chunk + new fact chunk + query), 10 price-change
//! pairs, 12 other semantic cases (paraphrase,
//! colloquial phrasing, cross-source reference) —
//! plus 6 unrelated distractor items so top-10 is
//! not trivial. Every query runs the FTS-only
//! baseline first (same corpus, same top-10
//! rule), then the hybrid at k ∈ {10, 60, 100};
//! the shipped constant is k=60 and the DoD is
//! hybrid hit@10 > 90% at k=60 + new-before-old
//! on all 20 pair cases.
//!
//! The corpus is realistic working Chinese
//! (mail / notes / calendar phrasing); it is NOT
//! real user data and says nothing about real
//! queries — the brief is honest about that (§1
//! 范围诚实说明). The numbers this test prints
//! are the numbers the verification record cites.
//!
//! The test needs the real model (candle
//! embeddings are the vector leg): it loads from
//! `BU2AGENT_TEST_MODEL_CACHE_DIR` (the probe-C
//! pre-placed cache on this VM) and SKIPS without
//! it — R3 never downloads a model in a test.
//! Deterministic: the model is deterministic
//! (probe C verified identical vectors across
//! runs) and the DB is a fresh temp file, so the
//! numbers are reproducible on any machine with
//! the cache.

use bu2_storage_graph::sqlite_store::{
    embed_chunks_for_source, index_source_payload, join_title_body, open_db, schema_version,
    search_chunks, search_chunks_hybrid_with_k, Embedder, IndexInput, SearchHit, SearchMode,
    DB_SCHEMA_VERSION, SOURCE_CALENDAR, SOURCE_MAIL, SOURCE_NOTES,
};

const NOW: i64 = 1_794_600_000_000;
const DAY_MS: i64 = 86_400_000;

/// One eval case: the query, the chunk that must
/// be in the top 10, and (for reschedule / price
/// pairs) the superseded chunk that must rank
/// below it.
struct Case {
    query: &'static str,
    target: String,
    old: Option<String>,
}

/// The body chunk of one corpus item
/// (`chunk-<source>-<id>-1`: chunk 0 is the
/// neutral title paragraph, chunk 1 the body).
fn body_chunk(source: &str, id: &str) -> String {
    format!("chunk-{source}-{id}-1")
}

fn item(source: &'static str, id: &str, body: &str, occurred_at: i64) -> IndexInput {
    IndexInput {
        source_type: source,
        source_id: id.to_string(),
        native_id: format!("native-{id}"),
        title: "通知".to_string(),
        heading_path: "通知".to_string(),
        body_text: join_title_body("通知", body),
        occurred_at,
        origin_device_id: "mac-local".to_string(),
    }
}

/// The corpus: (items, cases). Old facts sit 30
/// days before NOW, new facts 1 day before — the
/// new fact is the current one, and the decay
/// (180-day half-life) reflects that. Semantic
/// and distractor items vary.
fn corpus() -> (Vec<IndexInput>, Vec<Case>) {
    let old_at = NOW - 30 * DAY_MS;
    let new_at = NOW - DAY_MS;
    let mut items = Vec::new();
    let mut cases = Vec::new();
    // Reschedule pairs: (id stem, old body, new
    // body, query).
    for (stem, old_body, new_body, query) in [
        (
            "rs01",
            "周会改到下周三下午三点开",
            "周会改到下周五上午十点开",
            "周会改到什么时候开",
        ),
        (
            "rs02",
            "项目启动会原定下周一上午九点",
            "项目启动会改到周四下午两点",
            "启动会到底改到哪天了",
        ),
        (
            "rs03",
            "客户演示定在周二下午两点",
            "客户演示推迟到下周一上午十点",
            "客户演示什么时候做",
        ),
        (
            "rs04",
            "季度复盘会安排在周三下午",
            "季度复盘会改到周五上午十点",
            "季度复盘会改到几号",
        ),
        (
            "rs05",
            "签约时间定在周四下午三点",
            "签约改到下周二上午十一点",
            "签约改到什么时候",
        ),
        (
            "rs06",
            "新员工培训定于周一上午九点",
            "新员工培训改到周三下午两点",
            "培训改到哪天",
        ),
        (
            "rs07",
            "需求评审会原定周五下午三点",
            "需求评审会改到下周一下午四点",
            "评审会新的时间是哪天",
        ),
        (
            "rs08",
            "产品发布会定在月底三十号上午",
            "产品发布会提前到二十五号上午十点",
            "发布会提前到哪天",
        ),
        (
            "rs09",
            "面试安排在周三上午十点",
            "面试改到周四下午三点",
            "面试改到什么时候",
        ),
        (
            "rs10",
            "团建定在周六上午九点集合",
            "团建改到周日下午一点集合",
            "团建改到哪天几点",
        ),
    ] {
        let old_id = format!("eval-{stem}-old");
        let new_id = format!("eval-{stem}-new");
        items.push(item(SOURCE_MAIL, &old_id, old_body, old_at));
        items.push(item(SOURCE_MAIL, &new_id, new_body, new_at));
        cases.push(Case {
            query,
            target: body_chunk(SOURCE_MAIL, &new_id),
            old: Some(body_chunk(SOURCE_MAIL, &old_id)),
        });
    }
    // Price-change pairs.
    for (stem, old_body, new_body, query) in [
        (
            "pr01",
            "供应商报价单含税总价十二万八千元",
            "供应商最新报价含税总价十万五千元",
            "供应商现在报价多少",
        ),
        (
            "pr02",
            "打印机报价三千二百元一台",
            "打印机最新报价两千八百元一台",
            "打印机现在多少钱一台",
        ),
        (
            "pr03",
            "服务器年费一万二千元",
            "服务器续费涨到一万五千元一年",
            "服务器续费现在一年多少",
        ),
        (
            "pr04",
            "咨询费每小时八百元",
            "咨询费调整为每小时一千元",
            "咨询费每小时现在多少",
        ),
        (
            "pr05",
            "办公室月租两万元",
            "办公室月租涨到两万三千元",
            "办公室现在月租多少",
        ),
        (
            "pr06",
            "软件授权费每年五万元",
            "软件授权费降到每年四万元",
            "软件授权现在每年多少",
        ),
        (
            "pr07",
            "培训费每人一千五百元",
            "培训费每人降到一千二百元",
            "培训费每人现在多少",
        ),
        (
            "pr08",
            "广告投放预算每月三万元",
            "广告投放预算提到每月五万元",
            "广告每月预算现在多少",
        ),
        (
            "pr09",
            "差旅住宿标准每晚四百元",
            "差旅住宿标准提到每晚五百五十元",
            "住宿标准现在每晚多少",
        ),
        (
            "pr10",
            "会员年费九百九十八元",
            "会员年费涨到一千二百八十八元",
            "会员年费现在多少",
        ),
    ] {
        let old_id = format!("eval-{stem}-old");
        let new_id = format!("eval-{stem}-new");
        items.push(item(SOURCE_MAIL, &old_id, old_body, old_at));
        items.push(item(SOURCE_MAIL, &new_id, new_body, new_at));
        cases.push(Case {
            query,
            target: body_chunk(SOURCE_MAIL, &new_id),
            old: Some(body_chunk(SOURCE_MAIL, &old_id)),
        });
    }
    // Other semantic cases: (id, source, body,
    // occurred_at, query). Paraphrase, colloquial
    // phrasing, cross-source reference.
    for (id, source, body, at, query) in [
        (
            "se01",
            SOURCE_MAIL,
            "记得周五前把发票寄给财务部王会计",
            NOW - 2 * DAY_MS,
            "报销凭证寄到哪里去",
        ),
        (
            "se02",
            SOURCE_MAIL,
            "项目周会纪要：需求评审通过，进入开发阶段",
            NOW - 3 * DAY_MS,
            "评审过了没，接下来干啥",
        ),
        (
            "se03",
            SOURCE_NOTES,
            "王总说明天上午十点来公司谈合作",
            NOW - DAY_MS,
            "王总明天几点到",
        ),
        (
            "se04",
            SOURCE_MAIL,
            "客户要求把交付时间提前到本月底之前",
            NOW - 4 * DAY_MS,
            "货能不能早点送到",
        ),
        (
            "se05",
            SOURCE_MAIL,
            "下周一之前完成产品方案评审并同步给研发",
            NOW - 2 * DAY_MS,
            "方案评审啥时候要弄完",
        ),
        (
            "se06",
            SOURCE_MAIL,
            "老张昨天说合同要改期到下周三下午",
            NOW - 5 * DAY_MS,
            "合同啥时候签，改了吗",
        ),
        (
            "se07",
            SOURCE_CALENDAR,
            "下周三下午三点产品发布会，地点三楼会议室",
            NOW - DAY_MS,
            "发布会在哪开",
        ),
        (
            "se08",
            SOURCE_MAIL,
            "记得把会议纪要发到群里",
            NOW - 6 * DAY_MS,
            "纪要发群里了没",
        ),
        (
            "se09",
            SOURCE_MAIL,
            "服务器今晚十点停机维护两小时",
            NOW - DAY_MS,
            "服务器晚上几点不能用",
        ),
        (
            "se10",
            SOURCE_MAIL,
            "报销单贴好发票后交给小李",
            NOW - 7 * DAY_MS,
            "报销单给谁",
        ),
        (
            "se11",
            SOURCE_MAIL,
            "年假申请需要提前三天提交给人事",
            NOW - 10 * DAY_MS,
            "请年假要提前多久说",
        ),
        (
            "se12",
            SOURCE_NOTES,
            "李工电话 13812345678，负责售后",
            NOW - 8 * DAY_MS,
            "售后找谁，电话多少",
        ),
    ] {
        let id = format!("eval-{id}");
        items.push(item(source, &id, body, at));
        cases.push(Case {
            query,
            target: body_chunk(source, &id),
            old: None,
        });
    }
    // Distractors: unrelated items, varied times.
    for (id, body, at) in [
        ("d01", "今天天气不错，适合外出散步", NOW - 3 * DAY_MS),
        ("d02", "食堂新推出了麻辣烫窗口", NOW - 5 * DAY_MS),
        ("d03", "下周部门聚餐定在周五晚上", NOW - 2 * DAY_MS),
        (
            "d04",
            "新来的实习生叫小陈，坐在前台旁边",
            NOW - 20 * DAY_MS,
        ),
        ("d05", "公司停车场下周开始施工", NOW - 15 * DAY_MS),
        ("d06", "记得带伞，明天有雨", NOW - DAY_MS),
    ] {
        items.push(item(SOURCE_MAIL, &format!("eval-{id}"), body, at));
    }
    (items, cases)
}

/// 1-based rank of a chunk in a top-10 list,
/// `None` when absent.
fn rank_of(hits: &[SearchHit], chunk_id: &str) -> Option<usize> {
    hits.iter()
        .position(|hit| hit.chunk_id == chunk_id)
        .map(|index| index + 1)
}

#[test]
fn r3_eval_hit_at_10_and_new_before_old() {
    let Ok(cache_dir) = std::env::var("BU2AGENT_TEST_MODEL_CACHE_DIR") else {
        eprintln!(
            "SKIP r3 eval: BU2AGENT_TEST_MODEL_CACHE_DIR is not set (no pre-placed model cache on this machine)"
        );
        return;
    };
    let embedder =
        Embedder::load(std::path::Path::new(&cache_dir)).expect("load cached model");
    let (items, cases) = corpus();
    // The brief's minimums, pinned so a future
    // edit cannot silently shrink the set below
    // them (≥30 queries; reschedule ≥10; price
    // ≥10; other semantic ≥10).
    assert_eq!(cases.len(), 32, "eval queries");
    assert_eq!(
        cases.iter().filter(|c| c.old.is_some()).count(),
        20,
        "pair cases (reschedule 10 + price 10)"
    );
    assert_eq!(
        cases.iter().filter(|c| c.old.is_none()).count(),
        12,
        "other semantic cases"
    );
    let dir = std::env::temp_dir().join(format!("mock-r3-eval-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let path = dir.join("gateway.sqlite3");
    let mut conn = open_db(&path).expect("open db");
    assert_eq!(schema_version(&conn).expect("version"), 28);
    assert_eq!(DB_SCHEMA_VERSION, 28);
    {
        let tx = conn.transaction().expect("tx");
        for item in &items {
            index_source_payload(&tx, item, NOW).expect("index corpus item");
        }
        tx.commit().expect("commit corpus");
    }
    // Vectors for every chunk (the write path the
    // backfill uses, with the real model).
    for item in &items {
        let written = embed_chunks_for_source(
            &mut conn,
            item.source_type,
            &item.source_id,
            &|texts| embedder.embed(texts),
            NOW,
        )
        .expect("embed corpus item");
        assert_eq!(written, 2, "title + body chunks for {}", item.source_id);
    }
    let mut fts_hits = 0usize;
    let mut hits_by_k: [usize; 3] = [0, 0, 0];
    let ks = [10.0f64, 60.0, 100.0];
    let mut pair_failures: Vec<&str> = Vec::new();
    let mut hybrid60_misses: Vec<&str> = Vec::new();
    for case in &cases {
        let query_embedding = embedder.embed_one(case.query).expect("embed query");
        let fts = search_chunks(&conn, case.query, None, None, None, 10, 0, NOW)
            .expect("fts baseline");
        if rank_of(&fts, &case.target).is_some() {
            fts_hits += 1;
        }
        let mut ranks = [None; 3];
        let mut hybrid60: Vec<SearchHit> = Vec::new();
        for (i, k) in ks.iter().enumerate() {
            let hybrid = search_chunks_hybrid_with_k(
                &conn,
                case.query,
                None,
                None,
                None,
                10,
                0,
                NOW,
                SearchMode::Hybrid,
                Some(&query_embedding),
                *k,
            )
            .expect("hybrid");
            ranks[i] = rank_of(&hybrid, &case.target);
            if ranks[i].is_some() {
                hits_by_k[i] += 1;
            }
            if *k == 60.0 {
                hybrid60 = hybrid;
            }
        }
        if ranks[1].is_none() {
            hybrid60_misses.push(case.query);
        }
        if let Some(old) = &case.old {
            // New must rank above old at k=60; an
            // old chunk outside the top 10 counts
            // as rank 11 (below any top-10 hit).
            let new_rank = ranks[1].unwrap_or(11);
            let old_rank = rank_of(&hybrid60, old).unwrap_or(11);
            if new_rank >= old_rank {
                pair_failures.push(case.query);
            }
        }
        println!(
            "EVAL q={:?} fts_rank={:?} k10={:?} k60={:?} k100={:?}",
            case.query,
            rank_of(&fts, &case.target),
            ranks[0],
            ranks[1],
            ranks[2]
        );
    }
    let total = cases.len();
    println!(
        "EVAL total={total} fts_hit@10={fts_hits} ({:.1}%) hybrid_hit@10 k10={} ({:.1}%) k60={} ({:.1}%) k100={} ({:.1}%) pair_failures={}",
        fts_hits as f64 * 100.0 / total as f64,
        hits_by_k[0],
        hits_by_k[0] as f64 * 100.0 / total as f64,
        hits_by_k[1],
        hits_by_k[1] as f64 * 100.0 / total as f64,
        hits_by_k[2],
        hits_by_k[2] as f64 * 100.0 / total as f64,
        pair_failures.len()
    );
    // DoD (Q-R3-04 (a)): hybrid hit@10 > 90% at
    // the shipped k=60, and new-before-old on
    // every pair case.
    assert!(
        hits_by_k[1] * 100 > total * 90,
        "hybrid k=60 hit@10 {}/{} ({:.1}%) <= 90%; misses: {hybrid60_misses:?}",
        hits_by_k[1],
        total,
        hits_by_k[1] as f64 * 100.0 / total as f64
    );
    assert!(
        pair_failures.is_empty(),
        "new-before-old failures at k=60: {pair_failures:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
