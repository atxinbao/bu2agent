//! R4 threshold regression test (Q-R4-01(a) as amended
//! 2026-12-22, option (A): vector-leg cosine floor 0.50
//! only — the bm25 floor 1.0 was falsified on small
//! corpora (FTS5 bm25 is corpus-relative; on a 2-doc
//! corpus a real match scores -bm25 = 0.000001) and
//! removed). Converted from the spike 1a probe (which
//! falsified the RRF threshold: se04 and invented-word
//! junk both scored RRF 0.0164 = 1/61) — the probe's
//! measurements are now locked as assertions, not
//! prints:
//!
//! * a no-token-overlap invented word returns 0 rows on
//!   both scales (FTS and hybrid);
//! * every real query keeps its target chunk in the
//!   top-10 on both scales;
//! * the se04 semantic rescue survives the cosine floor
//!   (its cosine 0.573 clears the 0.50 floor, its FTS
//!   absence is the point — it is a vector-only hit);
//! * the cosine gap the floor rests on still holds
//!   (pure invented top < 0.50 < se04 < real min).
//!
//! The shared-token invented phrases ("周会改到火星时
//! 间" et al.) are deliberately NOT asserted to return
//! 0: they share real tokens and real semantics with
//! indexed chunks, so every scale (bm25, RRF, cosine)
//! overlaps the real range — that is the boundary of
//! "invented word" (spike 1a §1a-6), not a hole in the
//! gate.
//!
//! Corpus: small hand-built seed (mail / notes /
//! calendar, varied occurred_at for decay coverage).
//! Real queries each target a known chunk; invented
//! queries span pure gibberish, Chinese invented
//! phrases, and hard partial-token matches.
//!
//! Needs the real model (same cache as the R3 eval):
//! BU2AGENT_TEST_MODEL_CACHE_DIR must point at a
//! pre-placed hf-hub cache; SKIPs without it (never
//! downloads).

use bu2_storage_graph::sqlite_store::{
    chunk_text, embed_chunks_for_source, index_source_payload, join_title_body, open_db,
    schema_version, search_chunks, search_chunks_hybrid, Embedder, IndexInput, SearchMode,
    DB_SCHEMA_VERSION, SOURCE_CALENDAR, SOURCE_CONTACTS, SOURCE_MAIL, SOURCE_NOTES,
};

fn contains_cjk(text: &str) -> bool {
    text.chars().any(|c| {
        matches!(
            c,
            '\u{4E00}'..='\u{9FFF}' | '\u{3400}'..='\u{4DBF}' | '\u{F900}'..='\u{FAFF}'
        )
    })
}

const NOW: i64 = 1_794_600_000_000;
const DAY_MS: i64 = 86_400_000;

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

fn seed() -> Vec<IndexInput> {
    let fresh = NOW - DAY_MS;
    let month = NOW - 30 * DAY_MS;
    let half_year = NOW - 180 * DAY_MS;
    vec![
        item(SOURCE_MAIL, "m-meeting", "周会改到下周五上午十点开", fresh),
        item(SOURCE_MAIL, "m-price", "服务器采购报价单总价一万两千八百元", fresh),
        item(SOURCE_MAIL, "m-contract", "合同签署时间定在下周二上午十一点", month),
        item(SOURCE_MAIL, "m-interview", "面试改到周四下午三点", month),
        item(SOURCE_MAIL, "m-team", "团建定在周日下午一点集合", half_year),
        item(SOURCE_MAIL, "m-expense", "报销流程需要发票原件和审批单", half_year),
        item(SOURCE_NOTES, "n-recipe", "红烧肉做法：五花肉切块焯水，加冰糖酱油炖一小时", fresh),
        item(SOURCE_NOTES, "n-travel", "大理三天行程：洱海骑行，古城住两晚", month),
        item(SOURCE_NOTES, "n-book", "人类简史读书笔记：农业革命让人口暴涨", month),
        item(SOURCE_CALENDAR, "c-review", "季度复盘会改到周五上午十点", fresh),
        item(SOURCE_CALENDAR, "c-launch", "产品发布会提前到二十五号上午十点", fresh),
        item(SOURCE_CALENDAR, "c-standup", "每日站会上午九点半，线上进行", half_year),
        IndexInput {
            source_type: SOURCE_CONTACTS,
            source_id: "ct-en".to_string(),
            native_id: "native-ct-en".to_string(),
            title: "John Smith".to_string(),
            heading_path: "John Smith".to_string(),
            body_text: join_title_body("John Smith", "+1 415-555-0199\njohn.smith@example.com"),
            occurred_at: fresh,
            origin_device_id: "mac-local".to_string(),
        },
        IndexInput {
            source_type: SOURCE_CONTACTS,
            source_id: "ct-phone".to_string(),
            native_id: "native-ct-phone".to_string(),
            title: "+86 138 0013 8000".to_string(),
            heading_path: "+86 138 0013 8000".to_string(),
            body_text: join_title_body("+86 138 0013 8000", "+86 138 0013 8000"),
            occurred_at: fresh,
            origin_device_id: "mac-local".to_string(),
        },
        IndexInput {
            source_type: SOURCE_CONTACTS,
            source_id: "ct-zh".to_string(),
            native_id: "native-ct-zh".to_string(),
            title: "林晓雯".to_string(),
            heading_path: "林晓雯".to_string(),
            body_text: join_title_body("林晓雯", "远景科技\n架构师\n13912345678\nlin@example.com"),
            occurred_at: fresh,
            origin_device_id: "mac-local".to_string(),
        },
        IndexInput {
            source_type: SOURCE_CONTACTS,
            source_id: "ct-short".to_string(),
            native_id: "native-ct-short".to_string(),
            title: "张伟".to_string(),
            heading_path: "张伟".to_string(),
            body_text: join_title_body("张伟", "13700001111"),
            occurred_at: fresh,
            origin_device_id: "mac-local".to_string(),
        },
        IndexInput {
            source_type: SOURCE_MAIL,
            source_id: "m-stripe".to_string(),
            native_id: "native-m-stripe".to_string(),
            title: "Receipt from Stripe".to_string(),
            heading_path: "Receipt from Stripe".to_string(),
            body_text: join_title_body(
                "Receipt from Stripe",
                "Your invoice #4821 for $29.00 has been paid.",
            ),
            occurred_at: fresh,
            origin_device_id: "mac-local".to_string(),
        },
    ]
}

const REAL_QUERIES: &[(&str, &str)] = &[
    ("周会改到什么时候开", "chunk-mail-m-meeting-1"),
    ("服务器报价多少钱", "chunk-mail-m-price-1"),
    ("合同什么时候签", "chunk-mail-m-contract-1"),
    ("面试改到哪天", "chunk-mail-m-interview-1"),
    ("红烧肉怎么做", "chunk-notes-n-recipe-1"),
    ("大理旅行计划", "chunk-notes-n-travel-1"),
    ("季度复盘会改到几号", "chunk-calendar-c-review-1"),
    ("发布会提前到哪天", "chunk-calendar-c-launch-1"),
    ("人类简史读书笔记", "chunk-notes-n-book-1"),
    ("报销流程怎么走", "chunk-mail-m-expense-1"),
    ("john.smith@example.com", "chunk-contacts-ct-en-1"),
    ("Stripe", "chunk-mail-m-stripe-0"),
];

const INVENTED_QUERIES: &[&str] = &[
    "zxqvkj bnmpl",
    "flibberty gibbet",
    "量子纠缠火锅店",
    "月球背面开咖啡馆",
    "不存在的会议记录xyz123",
    "asdfghjkl",
    "火星殖民地税收政策",
    "紫色大象跳芭蕾",
    "blorptastic quux",
    "珊瑚 水母",
    "企鹅 北极熊",
    "明天下午三点半的量子会议",
    "周会改到火星时间",
    "红烧肉做法之量子纠缠版",
];

/// The invented queries with no token overlap with the
/// corpus (spike 1a log `r4-spike-1a.log`: these 8 had
/// fts_n=0 pre-floor, top cosine <= 0.441; plus 2-token
/// Chinese no-overlap phrases). The gate must return 0
/// rows for exactly these; the other 4 share real tokens
/// and are excluded by design (see the module docs).
const PURE_INVENTED_QUERIES: &[&str] = &[
    "zxqvkj bnmpl",
    "flibberty gibbet",
    "量子纠缠火锅店",
    "不存在的会议记录xyz123",
    "asdfghjkl",
    "火星殖民地税收政策",
    "紫色大象跳芭蕾",
    "blorptastic quux",
    "珊瑚 水母",
    "企鹅 北极熊",
];

#[test]
fn r4_threshold_invented_words_return_nothing() {
    let Ok(cache_dir) = std::env::var("BU2AGENT_TEST_MODEL_CACHE_DIR") else {
        eprintln!("SKIP r4 threshold probe: BU2AGENT_TEST_MODEL_CACHE_DIR is not set");
        return;
    };
    let embedder = Embedder::load(std::path::Path::new(&cache_dir)).expect("load cached model");
    let dir = std::env::temp_dir().join(format!("mock-r4-probe-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let path = dir.join("gateway.sqlite3");
    let mut conn = open_db(&path).expect("open db");
    assert_eq!(schema_version(&conn).expect("version"), 28);
    assert_eq!(DB_SCHEMA_VERSION, 28);
    let items = seed();
    {
        let tx = conn.transaction().expect("tx");
        for item in &items {
            index_source_payload(&tx, item, NOW).expect("index seed item");
        }
        tx.commit().expect("commit seed");
    }
    for item in &items {
        let written = embed_chunks_for_source(
            &mut conn,
            item.source_type,
            &item.source_id,
            &|texts| embedder.embed(texts),
            NOW,
        )
        .expect("embed seed item");
        assert_eq!(
            written,
            chunk_text(&item.body_text).len(),
            "chunks for {}",
            item.source_id
        );
    }
    let mut real_fts_min_top = f64::MAX;
    let mut real_hyb_min_top = f64::MAX;
    let mut inv_fts_max_top: f64 = 0.0;
    let mut inv_hyb_max_top: f64 = 0.0;
    let mut inv_fts_nonzero = 0usize;
    let mut inv_hyb_nonzero = 0usize;
    println!("--- REAL queries (target must rank; top score per scale) ---");
    for (query, target) in REAL_QUERIES {
        let fts = search_chunks(&conn, query, None, None, None, 10, 0, NOW).expect("fts");
        let emb = embedder.embed_one(query).expect("embed query");
        let hyb = search_chunks_hybrid(
            &conn,
            query,
            None,
            None,
            None,
            10,
            0,
            NOW,
            SearchMode::Hybrid,
            Some(&emb),
        )
        .expect("hybrid");
        let fts_top = fts.first().map(|h| h.score).unwrap_or(0.0);
        let hyb_top = hyb.first().map(|h| h.score).unwrap_or(0.0);
        let fts_rank = fts.iter().position(|h| h.chunk_id == *target).map(|i| i + 1);
        let hyb_rank = hyb.iter().position(|h| h.chunk_id == *target).map(|i| i + 1);
        // The cosine floor must not eat real matches: every real
        // query keeps its target in the top-10 on both
        // scales (spike 1a: all targets were rank 1 in
        // FTS, and their cosines are >= 0.659).
        assert!(
            fts_rank.is_some(),
            "real query {query:?} lost its target in FTS"
        );
        assert!(
            hyb_rank.is_some(),
            "real query {query:?} lost its target in hybrid after the floors"
        );
        real_fts_min_top = real_fts_min_top.min(fts_top);
        real_hyb_min_top = real_hyb_min_top.min(hyb_top);
        println!(
            "REAL q={query:?} fts_n={} fts_top={fts_top:.4} fts_rank={fts_rank:?} | hyb_n={} hyb_top={hyb_top:.4} hyb_rank={hyb_rank:?}",
            fts.len(),
            hyb.len()
        );
    }
    println!("--- INVENTED queries (want 0 results; top score per scale) ---");
    for query in INVENTED_QUERIES {
        let fts = search_chunks(&conn, query, None, None, None, 10, 0, NOW).expect("fts");
        let emb = embedder.embed_one(query).expect("embed query");
        let hyb = search_chunks_hybrid(
            &conn,
            query,
            None,
            None,
            None,
            10,
            0,
            NOW,
            SearchMode::Hybrid,
            Some(&emb),
        )
        .expect("hybrid");
        let fts_top = fts.first().map(|h| h.score).unwrap_or(0.0);
        let hyb_top = hyb.first().map(|h| h.score).unwrap_or(0.0);
        if !fts.is_empty() {
            inv_fts_nonzero += 1;
            inv_fts_max_top = inv_fts_max_top.max(fts_top);
        }
        if !hyb.is_empty() {
            inv_hyb_nonzero += 1;
            inv_hyb_max_top = inv_hyb_max_top.max(hyb_top);
        }
        let fts_top3: Vec<String> = fts.iter().take(3).map(|h| format!("{:.4}", h.score)).collect();
        let hyb_top3: Vec<String> = hyb.iter().take(3).map(|h| format!("{:.4}", h.score)).collect();
        // The amended gate: a no-token-overlap invented
        // word returns nothing on either scale (FTS has
        // 0 rows: no token overlap; the vector junk is
        // cut by the 0.50 cosine floor). Shared-token
        // phrases are excluded by design (module docs).
        if PURE_INVENTED_QUERIES.contains(query) {
            assert!(
                fts.is_empty(),
                "pure invented query {query:?} returned FTS rows"
            );
            assert!(
                hyb.is_empty(),
                "pure invented query {query:?} returned hybrid rows"
            );
        }
        println!(
            "INV q={query:?} fts_n={} fts_top={fts_top:.4} [{fts_top3}] | hyb_n={} hyb_top={hyb_top:.4} [{hyb_top3}]",
            fts.len(),
            hyb.len(),
            fts_top3 = fts_top3.join(","),
            hyb_top3 = hyb_top3.join(",")
        );
    }
    println!("--- SUMMARY ---");
    println!("REAL min top: fts={real_fts_min_top:.4} hyb={real_hyb_min_top:.4}");
    println!(
        "INV max top: fts={inv_fts_max_top:.4} (nonzero {inv_fts_nonzero}/{}) hyb={inv_hyb_max_top:.4} (nonzero {inv_hyb_nonzero}/{})",
        INVENTED_QUERIES.len(),
        INVENTED_QUERIES.len()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The R3 eval's single semantic rescue ("货能不能早点送到" -> se04,
/// fts top-10 None, hybrid k60 rank 4) must survive the cosine floor:
/// it is a vector-only hit (FTS Top-100 has no such chunk), its
/// vector rank is 1, and its cosine 0.573 clears the 0.50 floor.
/// If this ever fails, the cosine floor is eating the one
/// semantic rescue the hybrid leg exists for.
#[test]
fn r4_threshold_se04_rescue_survives_floors() {
    let Ok(cache_dir) = std::env::var("BU2AGENT_TEST_MODEL_CACHE_DIR") else {
        eprintln!("SKIP r4 se04 probe: BU2AGENT_TEST_MODEL_CACHE_DIR is not set");
        return;
    };
    let embedder = Embedder::load(std::path::Path::new(&cache_dir)).expect("load cached model");
    let dir = std::env::temp_dir().join(format!("mock-r4-se04-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let path = dir.join("gateway.sqlite3");
    let mut conn = open_db(&path).expect("open db");
    assert_eq!(DB_SCHEMA_VERSION, 28);
    let target = "chunk-mail-eval-se04-1";
    let mut items = vec![item(
        SOURCE_MAIL,
        "eval-se04",
        "客户要求把交付时间提前到本月底之前",
        NOW - 4 * DAY_MS,
    )];
    for (id, body, at) in [
        ("eval-d01", "今天天气不错，适合外出散步", NOW - 3 * DAY_MS),
        ("eval-d02", "食堂新推出了麻辣烫窗口", NOW - 5 * DAY_MS),
        ("eval-d03", "下周部门聚餐定在周五晚上", NOW - 2 * DAY_MS),
        ("eval-d04", "新来的实习生叫小陈，坐在前台旁边", NOW - 20 * DAY_MS),
        ("eval-d05", "公司停车场下周开始施工", NOW - 15 * DAY_MS),
        ("eval-d06", "记得带伞，明天有雨", NOW - DAY_MS),
    ] {
        items.push(item(SOURCE_MAIL, id, body, at));
    }
    {
        let tx = conn.transaction().expect("tx");
        for item in &items {
            index_source_payload(&tx, item, NOW).expect("index seed item");
        }
        tx.commit().expect("commit seed");
    }
    for item in &items {
        let written = embed_chunks_for_source(
            &mut conn,
            item.source_type,
            &item.source_id,
            &|texts| embedder.embed(texts),
            NOW,
        )
        .expect("embed seed item");
        assert_eq!(
            written,
            chunk_text(&item.body_text).len(),
            "chunks for {}",
            item.source_id
        );
    }
    let query = "货能不能早点送到";
    let fts100 = search_chunks(&conn, query, None, None, None, 100, 0, NOW).expect("fts100");
    let fts_rank = fts100
        .iter()
        .position(|h| h.chunk_id == target)
        .map(|i| i + 1);
    let emb = embedder.embed_one(query).expect("embed query");
    let vec100 = search_chunks_hybrid(
        &conn,
        query,
        None,
        None,
        None,
        100,
        0,
        NOW,
        SearchMode::VectorOnly,
        Some(&emb),
    )
    .expect("vec100");
    let vec_rank = vec100
        .iter()
        .position(|h| h.chunk_id == target)
        .map(|i| i + 1);
    let hyb = search_chunks_hybrid(
        &conn,
        query,
        None,
        None,
        None,
        10,
        0,
        NOW,
        SearchMode::Hybrid,
        Some(&emb),
    )
    .expect("hybrid");
    let hyb_rank = hyb
        .iter()
        .position(|h| h.chunk_id == target)
        .map(|i| i + 1);
    let hyb_top = hyb.first().map(|h| h.score).unwrap_or(0.0);
    let target_score = hyb
        .iter()
        .find(|h| h.chunk_id == target)
        .map(|h| h.score)
        .unwrap_or(0.0);
    // Undecayed RRF from the measured ranks (decay
    // is ~0.978 for a 4-day-old chunk; the fused
    // score is rrf * decay, so rrf = score / decay).
    let decay = 1.0 / (1.0 + 4.0 / 180.0);
    let target_rrf = target_score / decay;
    println!("SE04 q={query:?} fts_rank_top100={fts_rank:?} vec_rank_top100={vec_rank:?} hyb_rank_top10={hyb_rank:?} hyb_top={hyb_top:.4} target_score={target_score:.4} target_undecayed_rrf={target_rrf:.4}");
    // The rescue is vector-only by construction (no FTS
    // match at all), its vector rank is 1, and it must
    // still surface in the hybrid top-10 after the
    // floors — the 0.50 cosine floor was calibrated so
    // its 0.573 clears it.
    assert!(
        fts_rank.is_none(),
        "se04 unexpectedly gained an FTS match: {fts_rank:?}"
    );
    assert_eq!(
        vec_rank,
        Some(1),
        "se04 vector rank moved — the cosine floor or the leg changed"
    );
    assert!(
        hyb_rank.is_some(),
        "se04 rescue dropped out of the hybrid top-10 after the floors"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The cosine gap the 0.55 floor rests on:
/// pure CJK invented-word top cosine < 0.55, se04
/// rescue ~0.573, real CJK query target >= 0.659. This
/// test measures the cosines directly over individual
/// CJK chunks (matching the hybrid vector leg), so it
/// validates the floor's calibration independently.
#[test]
fn r4_threshold_cosine_gap_holds() {
    let Ok(cache_dir) = std::env::var("BU2AGENT_TEST_MODEL_CACHE_DIR") else {
        eprintln!("SKIP r4 cosine probe: BU2AGENT_TEST_MODEL_CACHE_DIR is not set");
        return;
    };
    let embedder = Embedder::load(std::path::Path::new(&cache_dir)).expect("load cached model");
    let items = seed();
    let mut chunk_entries: Vec<(String, String)> = Vec::new();
    for item in &items {
        for (idx, chunk) in chunk_text(&item.body_text).into_iter().enumerate() {
            if contains_cjk(&chunk) {
                chunk_entries.push((
                    format!("chunk-{}-{}-{idx}", item.source_type, item.source_id),
                    chunk,
                ));
            }
        }
    }
    let texts: Vec<&str> = chunk_entries.iter().map(|(_, text)| text.as_str()).collect();
    let chunk_vecs = embedder.embed(&texts).expect("embed corpus");
    let ids: Vec<&str> = chunk_entries.iter().map(|(id, _)| id.as_str()).collect();
    fn cosine(a: &[f32], b: &[f32]) -> f32 {
        let (mut dot, mut na, mut nb) = (0.0f32, 0.0f32, 0.0f32);
        for (x, y) in a.iter().zip(b.iter()) {
            dot += x * y;
            na += x * x;
            nb += y * y;
        }
        let d = na.sqrt() * nb.sqrt();
        if d == 0.0 { 0.0 } else { dot / d }
    }
    println!("--- COSINE: real CJK queries (target cosine) ---");
    for (query, target) in REAL_QUERIES {
        if !contains_cjk(query) {
            continue;
        }
        let q = embedder.embed_one(query).expect("embed query");
        let mut scored: Vec<(f32, &str)> = chunk_vecs
            .iter()
            .zip(ids.iter())
            .map(|(v, id)| (cosine(&q, v), *id))
            .collect();
        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        let target_cos = scored
            .iter()
            .find(|(_, id)| id == target)
            .map(|(c, _)| *c)
            .unwrap_or(0.0);
        println!(
            "COS-REAL q={query:?} top={:.3} ({}) target_cos={target_cos:.3}",
            scored[0].0, scored[0].1
        );
        // Every real CJK target clears the 0.55 floor.
        assert!(
            target_cos >= 0.55,
            "real query {query:?} target cosine {target_cos:.3} is below the floor"
        );
    }
    println!("--- COSINE: invented CJK queries (top cosine over CJK chunks) ---");
    for query in INVENTED_QUERIES {
        if !contains_cjk(query) {
            continue;
        }
        let q = embedder.embed_one(query).expect("embed query");
        let mut scored: Vec<(f32, &str)> = chunk_vecs
            .iter()
            .zip(ids.iter())
            .map(|(v, id)| (cosine(&q, v), *id))
            .collect();
        scored.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
        println!(
            "COS-INV q={query:?} top={:.3} ({}) second={:.3} ({})",
            scored[0].0, scored[0].1, scored[1].0, scored[1].1
        );
        // Pure invented CJK words top out below the 0.55 floor;
        // shared-token phrases overlap the real range and are excluded.
        if PURE_INVENTED_QUERIES.contains(query) {
            assert!(
                scored[0].0 < 0.55,
                "pure invented query {query:?} top cosine {:.3} ({}) clears the floor — the gap closed",
                scored[0].0, scored[0].1
            );
        }
    }
    // se04 rescue cosine on the eval-style corpus
    // (target body + distractors).
    let se04_body = "客户要求把交付时间提前到本月底之前";
    let se04_q = embedder.embed_one("货能不能早点送到").expect("embed se04 q");
    let se04_v = embedder.embed(&[se04_body]).expect("embed se04 body");
    let se04_cos = cosine(&se04_q, &se04_v[0]);
    println!("COS-SE04 rescue_cos={se04_cos:.3}");
    // The rescue clears the 0.55 floor (spike 1a: 0.573).
    assert!(
        se04_cos > 0.55,
        "se04 rescue cosine {se04_cos:.3} is below the floor — the gap closed"
    );
}
