"""
Automated PowerPoint Slide Deck Generator
=========================================
Project: News Article Analysis and Topic Extraction (Big Data Architecture)
Author: 7-Member Big Data Engineering Team
Purpose: Generates a publication-grade, 16:9 widescreen 18-slide PowerPoint deck (.pptx)
         complete with corporate color palette, team speaker badges, system architecture,
         embedded high-resolution visualization charts, and technical Q&A defense.
"""

import json
import os
from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.enum.text import PP_ALIGN
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE

def _read_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return default


def create_deck(output_pptx="presentation/News_Article_Analysis_Presentation.pptx"):
    print("[*] Generating 16:9 PowerPoint Presentation Deck...")
    os.makedirs(os.path.dirname(output_pptx), exist_ok=True)
    manifest = _read_json("data/evidence/atn_integration_manifest.json", {})
    eda = _read_json("data/analytical/atn_eda.json", {})
    model_evidence = _read_json("data/evidence/atn_model_evidence.json", {})
    atn_raw = int((manifest.get("layers", {}).get("raw", {}) or {}).get("rows", 0) or 0)
    atn_kept = int((manifest.get("layers", {}).get("processed", {}) or {}).get("all_the_news_rows", 0) or 0)
    atn_dedup = int((manifest.get("deduplication", {}) or {}).get("duplicate_rows", 0) or 0)
    atn_storage = manifest.get("storage", {}) or {}
    atn_sample = int((_read_json("data/analytical/atn_sample_manifest.json", {}) or {}).get("sample_rows", 0) or 0)
    atn_accuracy = ((model_evidence.get("final_test_performance", {}) or {}).get("accuracy"))
    atn_macro_f1 = ((model_evidence.get("final_test_performance", {}) or {}).get("macro_f1"))
    atn_text = (
        f"Raw corpus: {atn_raw:,} genuine rows / 36 Parquet files; "
        f"{atn_kept:,} kept after {atn_dedup:,} duplicate flags."
        if atn_raw else
        "All the News 2.1 raw corpus is optional and not present in this checkout."
    )
    
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank_layout = prs.slide_layouts[6] # Blank layout
    
    # Palette definition
    NAVY = RGBColor(18, 38, 58)        # Primary Dark #12263A
    TEAL = RGBColor(42, 157, 143)      # Accent Teal #2A9D8F
    SLATE = RGBColor(80, 95, 110)      # Secondary Muted #505F6E
    WHITE = RGBColor(255, 255, 255)
    DARK_TEXT = RGBColor(30, 41, 59)
    CARD_BG = RGBColor(255, 255, 255)
    BORDER_COLOR = RGBColor(226, 232, 240)

    def add_header(slide, title_text, category_text, speaker_name):
        """Adds a standardized, styled header banner to each slide."""
        # Top accent bar
        bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(0.1))
        bar.fill.solid()
        bar.fill.fore_color.rgb = TEAL
        bar.line.color.rgb = TEAL
        
        # Category label
        cat_box = slide.shapes.add_textbox(Inches(0.8), Inches(0.3), Inches(8), Inches(0.35))
        tf_cat = cat_box.text_frame
        tf_cat.word_wrap = True
        p_cat = tf_cat.paragraphs[0]
        p_cat.text = category_text.upper()
        p_cat.font.size = Pt(10)
        p_cat.font.bold = True
        p_cat.font.color.rgb = TEAL
        
        # Title
        title_box = slide.shapes.add_textbox(Inches(0.8), Inches(0.65), Inches(8.5), Inches(0.7))
        tf_title = title_box.text_frame
        tf_title.word_wrap = True
        p_title = tf_title.paragraphs[0]
        p_title.text = title_text
        p_title.font.size = Pt(22)
        p_title.font.bold = True
        p_title.font.color.rgb = NAVY
        
        # Speaker badge (top right)
        badge = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(9.8), Inches(0.4), Inches(2.7), Inches(0.6))
        badge.fill.solid()
        badge.fill.fore_color.rgb = RGBColor(237, 242, 247)
        badge.line.color.rgb = RGBColor(203, 213, 225)
        tf_b = badge.text_frame
        p_b = tf_b.paragraphs[0]
        p_b.text = f"Presenter: {speaker_name}"
        p_b.font.size = Pt(11)
        p_b.font.bold = True
        p_b.font.color.rgb = NAVY
        p_b.alignment = PP_ALIGN.CENTER

    def add_card(slide, left, top, width, height, title, items, highlight=False, font_size=11):
        """Renders an analytical content card with bullet points."""
        card = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, height)
        card.fill.solid()
        card.fill.fore_color.rgb = CARD_BG
        card.line.color.rgb = TEAL if highlight else BORDER_COLOR
        card.line.width = Pt(1.5 if highlight else 1)
        
        tf = card.text_frame
        tf.word_wrap = True
        tf.margin_left = Inches(0.3)
        tf.margin_right = Inches(0.3)
        tf.margin_top = Inches(0.25)
        tf.margin_bottom = Inches(0.2)
        
        p_head = tf.paragraphs[0]
        p_head.text = title
        p_head.font.size = Pt(14)
        p_head.font.bold = True
        p_head.font.color.rgb = NAVY
        p_head.space_after = Pt(10)
        
        for item in items:
            p = tf.add_paragraph()
            p.text = f"•  {item}"
            p.font.size = Pt(font_size)
            p.font.color.rgb = DARK_TEXT
            p.space_after = Pt(6)

    def add_figure_with_caption(slide, image_path, left, top, max_width, max_height, caption):
        """Embed an evidence PNG (if generated) with a consistent caption band."""
        image_box = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, max_width, max_height)
        image_box.fill.solid()
        image_box.fill.fore_color.rgb = RGBColor(237, 242, 247)
        image_box.line.color.rgb = BORDER_COLOR
        if os.path.exists(image_path):
            pic = slide.shapes.add_picture(image_path, left, top, width=max_width)
            if pic.height > max_height:
                scale = float(max_height) / float(pic.height)
                pic.width = int(pic.width * scale)
                pic.height = max_height
            pic.left = int(left + (max_width - pic.width) / 2)
            pic.top = int(top + (max_height - pic.height) / 2)
        else:
            pending = slide.shapes.add_textbox(int(left + Inches(0.2)), int(top + Inches(0.5)),
                                              int(max_width - Inches(0.4)), int(max_height - Inches(0.6)))
            tf_p = pending.text_frame
            tf_p.word_wrap = True
            p_p = tf_p.paragraphs[0]
            p_p.text = f"Figure pending: {image_path}"
            p_p.font.size = Pt(12)
            p_p.font.color.rgb = SLATE
            p_p.alignment = PP_ALIGN.CENTER
        cap = slide.shapes.add_textbox(int(left), int(top + max_height + Inches(0.05)),
                                      int(max_width), Inches(0.38))
        tf_cap = cap.text_frame
        tf_cap.word_wrap = True
        p_cap = tf_cap.paragraphs[0]
        p_cap.text = caption
        p_cap.font.size = Pt(10)
        p_cap.font.italic = True
        p_cap.font.color.rgb = SLATE
        p_cap.alignment = PP_ALIGN.CENTER

    # =========================================================================
    # SLIDE 1: Title Slide (Omar Hani)
    # =========================================================================
    s1 = prs.slides.add_slide(blank_layout)
    bg1 = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(7.5))
    bg1.fill.solid()
    bg1.fill.fore_color.rgb = NAVY
    bg1.line.color.rgb = NAVY

    t_box = s1.shapes.add_textbox(Inches(1.2), Inches(1.2), Inches(11), Inches(2.2))
    tf1 = t_box.text_frame
    p1 = tf1.paragraphs[0]
    p1.text = "News Article Analysis & Topic Extraction"
    p1.font.size = Pt(36)
    p1.font.bold = True
    p1.font.color.rgb = WHITE
    p1.space_after = Pt(10)

    p1_sub = tf1.add_paragraph()
    p1_sub.text = "An End-to-End Big Data Architecture & Machine Learning Pipeline"
    p1_sub.font.size = Pt(18)
    p1_sub.font.color.rgb = TEAL
    p1_sub.space_after = Pt(8)

    p1_sub2 = tf1.add_paragraph()
    p1_sub2.text = "Hadoop HDFS · YARN · MapReduce · Apache Spark · PySpark MLlib · MongoDB NoSQL · Streamlit"
    p1_sub2.font.size = Pt(13)
    p1_sub2.font.color.rgb = RGBColor(190, 205, 220)

    # Team Roster Card on Title Slide
    team_card = s1.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(1.2), Inches(3.8), Inches(10.9), Inches(2.8))
    team_card.fill.solid()
    team_card.fill.fore_color.rgb = RGBColor(26, 50, 74)
    team_card.line.color.rgb = TEAL
    tf_team = team_card.text_frame
    p_th = tf_team.paragraphs[0]
    p_th.text = "7-Member Engineering Team (The Distributed Insights Collective):"
    p_th.font.size = Pt(13)
    p_th.font.bold = True
    p_th.font.color.rgb = TEAL
    p_th.space_after = Pt(8)

    members = [
        "1. Omar Hani (692400470) — Project Lead & Architect",
        "2. Mohammed Hossam (692400713) — Hadoop & MapReduce Specialist",
        "3. Yasmine Mohamed (692400546) — PySpark Engineer (Stage 4b CV)",
        "4. Shehab Osama (692400743) — NLP, Sentiment & ML Scientist (both CVs)",
        "5. Mohamed Ibrahim (692300381) — MongoDB NoSQL Specialist",
        "6. Mohamed Magdi (692400704) — Visualization Lead (model-labelled Command Center)",
        "7. Mazen Salem (692400708) — QA, Benchmarking & Defense Lead"
    ]
    for m in members:
        pm = tf_team.add_paragraph()
        pm.text = m
        pm.font.size = Pt(11)
        pm.font.color.rgb = WHITE
        pm.space_after = Pt(2)

    # Explicit end-to-end journey strip: raw news -> ... -> findings.
    journey = s1.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE, Inches(1.2), Inches(6.72), Inches(10.9), Inches(0.42)
    )
    journey.fill.solid()
    journey.fill.fore_color.rgb = RGBColor(13, 31, 48)
    journey.line.color.rgb = TEAL
    tf_journey = journey.text_frame
    tf_journey.margin_top = Inches(0.02)
    tf_journey.margin_bottom = Inches(0.02)
    pj = tf_journey.paragraphs[0]
    pj.text = (
        "DATA JOURNEY:  Raw CSV / RSS  →  Collector + JSONL  →  Schema + cleaning  →  "
        "HDFS / MapReduce  →  PySpark LDA + ML  →  Structured Streaming  →  "
        "Parquet / MongoDB  →  Streamlit + HTML  →  Findings"
    )
    pj.font.size = Pt(8.2)
    pj.font.bold = True
    pj.font.color.rgb = TEAL
    pj.alignment = PP_ALIGN.CENTER

    # =========================================================================
    # SLIDE 2: Problem Definition & 5Vs (Omar Hani)
    # =========================================================================
    s2 = prs.slides.add_slide(blank_layout)
    add_header(s2, "Problem Definition & The 5Vs of Big News Data", "Domain & Scale Scoping", "Omar Hani")
    add_card(s2, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "The Real-World Business Challenge", [
        "Global news wires publish millions of full-text articles daily.",
        "Manual human synthesis is impossible at high dissemination velocity.",
        "Crucial market, regulatory, and technical shifts are buried in unstructured text.",
        "Why Spreadsheets Fail: Excel 1.04M row ceiling; crashes on multi-paragraph text; cannot store 5,000-dimensional sparse matrices; no iterative Bayesian ML solvers.",
        "Core Objective: Build a horizontally scalable, automated pipeline discovering latent topics, quantifying sentiment, and tracking temporal trajectories."
    ])
    add_card(s2, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "The 5Vs Framework Applied to News", [
        "Volume: 17,233 raw committed rows (6,000 synthetic + 10,712 Reuters + 521 live); 17,058 unique after dedup. No Kaggle file is bundled.",
        "Velocity: Accommodates high-frequency wire bursts (sub-minute breaking news).",
        "Variety: Heterogeneous mix of raw prose, semi-structured author metadata, HTML markup, and dense ML probability vectors.",
        "Veracity: Filters web-scraping noise (HTML tags, entities, URLs) and imputes missing author bylines.",
        "Value: Generates quantitative market risk signals, regulatory early warnings, and competitor intelligence."
    ], highlight=True)

    # =========================================================================
    # SLIDE 2b: Production-Scale All the News 2.1 integration (Omar Hani)
    # =========================================================================
    s_atn = prs.slides.add_slide(blank_layout)
    add_header(
        s_atn,
        "Production Scale: Complete All the News 2.1 Integration",
        "Five-Layer Data Architecture & Storage Optimization",
        "Omar Hani",
    )
    add_card(s_atn, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "Full-Corpus Processing", [
        atn_text,
        "One bounded-memory PySpark pass normalizes text/dates, computes 128-bit hashes and flags URL, title+content and exact-content duplicates with deterministic window functions.",
        "The legacy 500,000-record cap is not applied; genuine and synthetic rows stay separated by collection_source and is_synthetic.",
        "Full-corpus EDA covers every audited raw row: publishers, canonical sections, years, months, word-count quantiles and missing-value rates; the 2,550,235 deduplicated rows are reported separately.",
        "Raw Parquet files remain byte-for-byte unchanged; per-file SHA-256 digests are recorded in the manifest.",
    ], font_size=10)
    storage_text = (
        f"Storage: raw {float(atn_storage.get('raw_bytes', 0)) / 1e9:.2f} GB; "
        f"interim audit {float(atn_storage.get('interim_bytes', 0)) / 1e6:.1f} MB; "
        f"processed index {float(atn_storage.get('processed_bytes', 0)) / 1e6:.1f} MB."
        if atn_storage else
        "The raw layer is the only full-text copy; interim and processed layers store hashes and metadata."
    )
    model_text = (
        f"Documented deterministic sample: {atn_sample:,} rows (seed 42); "
        "VADER, 10-topic MiniBatchNMF and the section classifier use capped text resolved from raw."
    )
    metric_text = (
        f"Section classifier untouched-test accuracy {atn_accuracy:.4f}, macro-F1 {atn_macro_f1:.4f}."
        if isinstance(atn_accuracy, (int, float)) and isinstance(atn_macro_f1, (int, float))
        else "Model evidence is regenerated by src/atn_analytics.py when the raw corpus is present."
    )
    add_card(s_atn, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "Single Text Lake & Model Evidence", [
        storage_text,
        "Earlier runs duplicated every article body in interim/ and processed/, pushing the project above 8.5 GB without analytical value.",
        "Article bodies now remain only in raw; the analytical sample resolves capped text with a Spark hash join.",
        model_text,
        metric_text,
        "Dashboard badges and counts read the manifest/EDA/evidence JSON rather than hard-coded numbers.",
    ], highlight=True, font_size=9)

    # =========================================================================
    # SLIDE 3: Ingestion & Storage: HDFS & YARN (Mohammed Hossam)
    # =========================================================================
    s3 = prs.slides.add_slide(blank_layout)
    add_header(s3, "Distributed Storage Layer: Hadoop HDFS & YARN", "Cluster Infrastructure", "Mohammed Hossam")
    add_card(s3, Inches(0.8), Inches(1.6), Inches(5.6), Inches(3.15), "Hadoop Distributed File System (HDFS)", [
        "Block Architecture: Files are automatically split into 128 MB blocks distributed across DataNodes.",
        "3x Replication Factor: Guarantees zero data loss even if two storage nodes fail simultaneously.",
        "Rack-Aware Placement: Distributes block replicas across distinct server racks to safeguard against switch or power failures.",
        "NameNode Metadata Master: Maintains the in-memory namespace tree and block mapping with secondary checkpointing.",
        "Massive Streaming Throughput: Designed for sequential read operations over large multi-gigabyte text corpora."
    ])
    add_card(s3, Inches(6.8), Inches(1.6), Inches(5.7), Inches(3.15), "Apache YARN Resource Management", [
        "Decoupled Architecture: Separates resource management from compute execution models.",
        "ResourceManager: Global arbiter allocating CPU core and memory containers across concurrent jobs.",
        "NodeManager: Per-worker agent monitoring container resource utilization and heartbeat health.",
        "Multi-Tenancy Scheduling: Enforces CapacityScheduler queues ensuring batch MapReduce jobs and in-memory Spark pipelines co-exist without resource starvation.",
        "Dynamic Allocation: Scales worker containers elastically based on pending shuffle stage demand."
    ], highlight=True)

    # Rendered end-to-end architecture diagram (report section 3.1)
    add_figure_with_caption(
        s3, "presentation/architecture.png",
        Inches(0.8), Inches(4.9), Inches(11.7), Inches(1.65),
        "End-to-end architecture (rendered from report §3.1)"
    )

    # =========================================================================
    # SLIDE 4: First-Pass Processing: MapReduce (Mohammed Hossam)
    # =========================================================================
    s4 = prs.slides.add_slide(blank_layout)
    add_header(s4, "Batch Processing: Hadoop MapReduce Tokenization", "Distributed Batch Layer", "Mohammed Hossam")
    add_card(s4, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "MapReduce Architecture & Execution", [
        "Hadoop Streaming Integration: Executes standard POSIX stream pipes connecting Python mapper and reducer.",
        "Mapper (mapper.py): Streams raw CSV; applies compiled regex stripping HTML, URLs, and entities; purges English stopwords; emits (term, 1) and bigrams.",
        "Hadoop Shuffle & Sort: Native cluster-wide hash partitioning and external merge-sorting by key.",
        "Reducer (reducer.py): State-machine aggregation in O(1) worker memory; enforces min-frequency threshold (N >= 5) to discard singleton noise.",
        "Production HDFS Command: hadoop jar hadoop-streaming.jar -mapper 'python3 mapper.py' -reducer 'python3 reducer.py'."
    ])
    add_card(s4, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "MapReduce Verification & Results", [
        "Throughput: Processed 6,000 raw news articles in ~2.5 seconds locally (streaming run).",
        "Extracted Vocabulary: 2,255 unique filtered terms and bigram phrases.",
        "Top Term Frequencies: 'across' (5,185), 'trade' (4,859), 'industry' (4,266), 'throughput' (4,211), 'benchmark' (4,153).",
        "Top Bigrams: 'BI_trade_offs' (3,584), 'BI_benchmark_metrics' (3,032), 'BI_fiscal_quarters' (3,032).",
        "Role in Multi-Tier Stack: Disk-streaming first pass that never overflows worker RAM, feeding cleaned text downstream."
    ], highlight=True)

    # =========================================================================
    # SLIDE 5: Hadoop Ecosystem Services (Mohammed Hossam)
    # =========================================================================
    s_eco = prs.slides.add_slide(blank_layout)
    add_header(s_eco, "The Wider Hadoop Ecosystem: Hive, HBase, Pig, Sqoop, Flume, Oozie, ZooKeeper",
               "Cluster Infrastructure", "Mohammed Hossam")
    add_card(s_eco, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "Analytical & Storage Services", [
        "Hive: External Parquet warehouse tables; 6 HiveQL analytical rollups (topic volume, sentiment ranking, MoM change) with partition pruning.",
        "HBase: Column-family NoSQL store (cf_meta/cf_nlp/cf_raw) with salted row keys across 16 regions; 2,000 enriched articles loaded.",
        "Pig: Pig Latin ETL (LOAD/FOREACH/FILTER/GROUP/JOIN/STORE); 3 scripts, 519K tokens aggregated.",
        "Sqoop: Bulk RDBMS <-> HDFS transfer via SQLite staging; 6,008 rows imported, 6,000 exported.",
        "Cluster Computing: YARN CapacityScheduler queues sized from measured on-disk volume; core-site/hdfs-site/yarn-site/mapred-site XML emitted."
    ])
    add_card(s_eco, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "Streaming, Orchestration & Coordination", [
        "Flume: Spooling-directory agent -> in-memory channel -> HDFS sink; 500 JSON events (103,790 bytes) streamed.",
        "Oozie: Workflow + coordinator DAG (sqoop -> pig -> hive -> spark -> shell); final status SUCCEEDED, 5/5 actions.",
        "ZooKeeper: 11 znodes (6 ephemeral) for leader election, distributed config and locks; 3 watches fired.",
        "HDFS: Real client simulation — 128 MB block splitting, 3x replication, NameNode fsimage, 0 missing blocks.",
        "Verified Live: 9/9 ecosystem modules executed, 0 failures; 77 production-equivalent `hdfs dfs` commands emitted by the local simulation."
    ], highlight=True)

    # =========================================================================
    # SLIDE 6: Distributed Engine: Spark & PySpark (Yasmine Mohamed)
    # =========================================================================
    s5 = prs.slides.add_slide(blank_layout)
    add_header(s5, "In-Memory Compute Engine: Apache Spark & PySpark", "In-Memory Distributed Core", "Yasmine Mohamed")
    add_card(s5, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "PySpark Architectural Advantages", [
        "In-Memory DAG Execution: 10x to 100x faster than disk-bound MapReduce for iterative machine learning.",
        "Catalyst SQL Optimizer: Compiles query expressions into optimized JVM bytecode, minimizing Py4J overhead.",
        "Resilient Distributed Datasets (RDDs): Lineage graphs ensure automated partition recovery upon worker node failure.",
        "Explicit Schema Enforcement: Strict StructType declaration across 12 attributes prevents schema drift.",
        "Native Regex Text Cleansing: regexp_replace purges web noise in parallel across all worker executor cores."
    ])
    add_card(s5, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "7-Stage Distributed Pipeline Execution", [
        "Stage 1: Strict schema ingestion (6,000 raw documents ingested).",
        "Stage 2: Imputation & text hygiene (6,000 clean valid records).",
        "Stage 3: Tokenizer → StopWordsRemover → CountVectorizer term counts (5K vocab) feed LDA; IDF for downstream TF-IDF analytics.",
        "Stage 4/4b: PySpark MLlib Online LDA (k=6, 20 iterations) + 3-fold CV (4.9332±0.0058 held-out log perplexity).",
        "Stage 5: Dominant topic inference & VADER sentiment scoring UDFs.",
        "Stage 6: Multi-dimensional aggregations (publisher & temporal rollups).",
        "Stage 7: Columnar Parquet lakehouse & JSON analytics export (174.3s total incl. CV)."
    ], highlight=True)

    # =========================================================================
    # SLIDE 6: Lakehouse Parquet Storage (Yasmine Mohamed)
    # =========================================================================
    s6 = prs.slides.add_slide(blank_layout)
    add_header(s6, "Enterprise Lakehouse: Snappy Partitioned Parquet", "Columnar Storage Architecture", "Yasmine Mohamed")
    add_card(s6, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "Parquet Storage Optimizations", [
        "Columnar Layout: Organizes values by column rather than row, maximizing compression ratios.",
        "Snappy Compression: Yields ~92.6% storage size reduction over raw CSV (92.58% in the artifacts) while maintaining fast decompression speed.",
        "Dictionary Encoding: Compresses repetitive string attributes (publisher, category, author) into compact integer tokens.",
        "Predicate Pushdown: Pushes filters directly to the storage reader level, avoiding loading unused columns into RAM.",
        "Cross-Platform Resilience: Native Spark writer with automatic PyArrow fallback for Windows environments."
    ])
    add_card(s6, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "Two-Level Partitioning Strategy", [
        "Partition Structure: Stored hierarchically on disk as /year=YYYY/month=MM/.",
        "Partition Pruning: Querying a specific time window skips 95% of disk I/O by ignoring non-matching directories.",
        "Lakehouse Interoperability: Parquet partitions can be queried directly by Spark SQL, Trino/Presto, Hive, or DuckDB.",
        "Immutability: Partition directories provide atomic overwrite capabilities without locking the entire dataset.",
        "Enterprise Readiness: Aligns with modern Medallion Lakehouse patterns (Bronze raw -> Silver clean -> Gold analytics)."
    ], highlight=True)

    # =========================================================================
    # SLIDE 7: Feature Engineering & TF-IDF (Shehab Osama)
    # =========================================================================
    s7 = prs.slides.add_slide(blank_layout)
    add_header(s7, "Distributed Feature Engineering & TF-IDF", "NLP Pipeline", "Shehab Osama")
    add_card(s7, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "Distributed Text Transformation Pipeline", [
        "RegexTokenizer: Splits cleaned prose into token arrays on whitespace with minTokenLength=3.",
        "Domain Stopwords Removal: Combines standard NLTK English stopwords with custom journalistic tokens ('said', 'bloomberg', 'reuters').",
        "CountVectorizer: Builds a 5,000-term vocabulary with minDF=3.0 (terms must appear in >= 3 documents).",
        "IDF Transformer: Computes Inverse Document Frequency log-scaling for downstream TF-IDF analytics; LDA consumes CountVectorizer term counts, not TF-IDF weights.",
        "Sparse Vector Representation: Compresses high-dimensional vectors, preserving memory across worker partitions."
    ])
    add_card(s7, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "TF-IDF Mathematical Formulation", [
        "Term Frequency: TF(t, d) = count of term t in document d.",
        "Inverse Document Frequency: IDF(t, D) = log((|D| + 1) / (DF(t, D) + 1)).",
        "Combined Score: TF-IDF(t, d, D) = TF(t, d) * IDF(t, D).",
        "Statistical Effect: Highlights highly specific domain keywords (e.g. 'qubit', 'oncology', 'subpoena') while suppressing common conversational vocabulary.",
        "Vocabulary Efficiency: 438 high-signal term counts selected for LDA topic discovery (5,000-term rerun of the k sweep is future work)."
    ], highlight=True)

    # =========================================================================
    # SLIDE 8: LDA Topic Modeling (Shehab Osama)
    # =========================================================================
    s8 = prs.slides.add_slide(blank_layout)
    add_header(s8, "Machine Learning: PySpark MLlib Latent Dirichlet Allocation", "Unsupervised Topic Discovery", "Shehab Osama")
    add_card(s8, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "LDA Mathematical Foundation", [
        "Hierarchical Bayesian Model: Documents are mixtures of K topics; topics are distributions over vocabulary V.",
        "Dirichlet Priors: theta_d ~ Dir(alpha) governs document-topic mix; beta_k ~ Dir(eta) governs topic-word mix.",
        "Online Variational Bayes: Evaluates mini-batches iteratively, enabling linear scaling over massive corpora.",
        "Model Selection: src/lda_topic_selection.py swept k in [3,12] on 438 terms (data/lda_k_sweep.json); the statistical knee rule selected k=3, while production keeps fixed k=6 for interpretability/cross-corpus comparability — an engineering choice, not a proven optimum.",
        "Stage 4b: every production run now executes 3-fold LDA CV at k=6; held-out log perplexity 4.9332±0.0058 synthetic and 7.2349±0.0306 Reuters.",
        "Topic Confidence: Achieved >99% average dominant topic assignment probability across 6,000 documents."
    ])
    add_card(s8, Inches(6.8), Inches(1.6), Inches(5.7), Inches(3.15), "Discovered Latent Topic Portfolio (k=6)", [
        "Topic 0 - Clinical Medicine & Genomics: 951 articles (15.8%); breakthrough, clinical, phase iii, trial, oncology.",
        "Topic 1 - Grid Decarbonization & Clean Energy: 723 (12.1%); trade, offs, climate, battery, grid, capacity.",
        "Topic 2 - Quantum Physics & Advanced Materials: 470 (7.8%); quantum, coherence, qubit, spectroscopic, lattice.",
        "Topic 3 - Markets, Politics & Regulation: 2,386 (39.8%); Business + Politics merge; capital, trade, benchmark, empirical.",
        "Topic 4 - Unused: no dominant assignments (one LDA component attracts zero documents).",
        "Topic 5 - AI Infrastructure & Compute: 1,470 (24.5%); data, throughput, cluster, latency, inference.",
        "Labelling: post-hoc majority category per cluster; clustering stays unsupervised; diagnostics in metadata.label_diagnostics."
    ], highlight=True, font_size=9)

    # Honest k-selection evidence figure (438-term sweep; knee rule k=3, production k=6)
    add_figure_with_caption(
        s8, "visualizations/lda_k_sweep.png",
        Inches(6.8), Inches(4.9), Inches(5.7), Inches(1.65),
        "k sweep (438 terms): knee selects k=3; production keeps k=6; unsupervised 3-fold CV at k=6 = 4.9332 ± 0.0058 held-out log perplexity"
    )

    # =========================================================================
    # SLIDE 10: Real-World Corpus Validation (Omar Hani)
    # =========================================================================
    s_real = prs.slides.add_slide(blank_layout)
    add_header(s_real, "Real-World Corpus Validation: Reuters-21578 Wire Archive",
               "Dataset & Generalisation", "Omar Hani")
    add_card(s_real, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "Authentic Full-Text Dataset", [
        "Source: NLTK reuters package (nltk.org/nltk_data; original UCI KDD archive) - genuine Reuters wire text, research-use licence, not headlines.",
        "Ingested: 10,712 full-text articles (1,377,941 words; mean 128.6 words/article).",
        "Ground Truth: 90 Reuters topic categories in the source taxonomy (25 sampled labels recorded in provenance.json; acq, crude, earn, trade, cpu...).",
        "Authenticity: the 6,000-article benchmark is synthetic; no Kaggle file is redistributed or used for any reported metric.",
        "Honest Provenance: Reuters-21578 carries no timestamps, so dates are derived deterministically across 2024-2025 for year/month partitioning.",
        "Schema-Faithful: Mapped to the identical 12-column canonical contract, so zero pipeline code changes were required."
    ], font_size=9)
    add_card(s_real, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "Leakage-Safe Validation (Phase 2 Authoritative)", [
        "Phase 2 Headline: 92.69% accuracy / 0.8356 macro-F1 / 0.9262 weighted-F1 on 1,887 group-disjoint Reuters test rows (7,547 train); 0 groups cross the split.",
        "Leakage Controls: content-hash + normalized-title + canonical-URL union-find groups, StratifiedGroupKFold (seed 42), and every preprocessing stage plus regParam CV fitted on the training split only.",
        "Synthetic Benchmark: recorded not_evaluable - 5,947 rows collapse to 610 template groups and Business/Politics are absent from test, so no synthetic score is published.",
        "Historical Row-Level Harness (retained): scikit-learn 92.57% / 0.8423 macro-F1; Spark MLlib 92.57% / 0.8411 across 17 categories (80/20 split).",
        "Unsupervised CV: Stage 4b 3-fold LDA at k=6 gives held-out log perplexity 4.9332±0.0058 synthetic / 7.2349±0.0306 Reuters, emitted with every pipeline run.",
        "Live RSS Feed: 521 deduplicated articles - BBC 165, NYT 272, NPR 54, CBS 30 - through genuine Spark Structured Streaming (7-day watermark, dropDuplicates, reused VADER + fitted-LDA terms): 0 duplicate IDs, 172 alerts, restart adds 0. Labels: 19 term-overlap + 502 feed-category, 0 Unassigned.",
        "Validation: 250 automated tests pass; exact Spark Linear SHAP verified (99.51% lexical, err 2.13e-14); historical SHA-256 unchanged."
    ], highlight=True, font_size=8.0)

    # =========================================================================
    # SLIDE 11: NoSQL Serving Layer: MongoDB (Mohamed Ibrahim)
    # =========================================================================
    s9 = prs.slides.add_slide(blank_layout)
    add_header(s9, "NoSQL Serving Layer: MongoDB Polymorphic Documents", "Persistence & Query Serving", "Mohamed Ibrahim")
    add_card(s9, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "Why NoSQL Over Relational Databases?", [
        "Polymorphic Schema: News stories carry dynamic metadata (varying author lists, web URLs, categories).",
        "Nested Complex Data: Stores topic distribution probability vectors and token arrays directly in one BSON document.",
        "Eliminates Slow JOINs: Relational SQL requires 4 normalized tables; MongoDB retrieves the full document in a single key lookup.",
        "Horizontal Sharding: Partitions collection across replica sets using article_id as shard key.",
        "Resilient Ingestion: PyMongo pipeline supports live daemon connections with automated fallback to structured offline BSON export."
    ])
    add_card(s9, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "Three Specialized Collection Topologies", [
        "Collection 1: 'articles' — 5,000 enriched full-text news records with assigned topic IDs, confidence scores, and sentiment.",
        "Collection 2: 'topic_definitions' — 6 documents containing top 12 keywords, Dirichlet beta weights, and descriptive labels.",
        "Collection 3: 'publisher_analytics' — 40 documents with pre-aggregated publisher-topic cross-tabulations for instant UI loading.",
        "Decoupled Architecture: Downstream dashboards read from MongoDB without burdening Spark compute workers.",
        "JSON/BSON Artifacts: Fully inspectable in data/mongodb_offline_collections/."
    ], highlight=True)

    # =========================================================================
    # SLIDE 10: Indexing & Aggregations (Mohamed Ibrahim)
    # =========================================================================
    s10 = prs.slides.add_slide(blank_layout)
    add_header(s10, "MongoDB Performance: Indexing & Aggregation Pipelines", "Query Optimization", "Mohamed Ibrahim")
    add_card(s10, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "High-Performance Indexing Strategy", [
        "Compound B-tree Index: db.articles.createIndex({ 'dominant_topic': 1, 'date': -1 }).",
        "Index Performance Gain: Reduces temporal filtering within topics from O(N) full table scans to O(log N) index seeks.",
        "Text Search Index: db.articles.createIndex({ 'title': 'text', 'topic_label': 'text' }).",
        "Full-Text Keyword Retrieval: Supports sub-millisecond keyword lookups across headlines.",
        "Covered Queries: Common dashboard queries are served directly from RAM index memory without touching disk."
    ])
    add_card(s10, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "MongoDB Aggregation Pipeline", [
        "Multi-Stage Analytical Processing: Executes server-side group-by transformations natively inside MongoDB.",
        "Stage 1 ($match): Filters articles where sentiment_polarity != 0.0.",
        "Stage 2 ($group): Groups by $topic_label; computes $sum for volume, $avg for sentiment, and $avg for article length.",
        "Stage 3 ($sort): Sorts descending by article volume for instant executive reporting.",
        "Real-Time Analytics: Offloads descriptive metric rollups from front-end web dashboards."
    ], highlight=True)

    # =========================================================================
    # SLIDE 11: Visual Analytics: Volume & Publisher Bias (Mohamed Magdi)
    # =========================================================================
    s11 = prs.slides.add_slide(blank_layout)
    add_header(s11, "Visual Analytics: Topic Volume & Publisher Coverage", "Descriptive Intelligence", "Mohamed Magdi")
    
    # Left: Explanation card
    add_card(s11, Inches(0.8), Inches(1.6), Inches(5.2), Inches(5.3), "Publisher Mix Mirrors Corpus Base Rates (Null Result)", [
        "Every publisher allocates 38.3-41.6% to Markets, Politics & Regulation and 21.0-26.8% to AI Infrastructure & Compute.",
        "Clinical is 14.5-17.1%, Clean Energy 10.7-13.9% and Quantum 6.8-9.4% - no strong publisher specialization.",
        "WSJ highest AI (26.8%); Reuters highest Markets (41.6%); FT highest Clean Energy (13.9%); NYT highest Quantum (9.4%).",
        "Computed from data/pipeline_analytics_summary.json publisher_distribution.",
        "Because the synthetic generator assigns topic/category independently of publisher, this is a null validation check - not evidence of editorial bias.",
        "Reuters-21578 is single-publisher: source x topic lift is undefined. The real-corpus view therefore reports the within-publisher topic mix and top-topic share; the topic specificity table remains valid.",
        "Managerial Takeaway: publisher priors are unnecessary for this synthetic corpus; real corpora should be re-tested."
    ], font_size=8.5)
    
    # Right: Embed Heatmap Image
    img_path1 = "visualizations/publisher_topic_heatmap.png"
    if os.path.exists(img_path1):
        s11.shapes.add_picture(img_path1, Inches(6.3), Inches(1.6), width=Inches(6.2))
    else:
        add_card(s11, Inches(6.3), Inches(1.6), Inches(6.2), Inches(5.3), "Chart: Publisher Topic Heatmap", ["Graphic file visualizations/publisher_topic_heatmap.png"])

    # =========================================================================
    # SLIDE 12: Sentiment & Temporal Trends (Mohamed Magdi)
    # =========================================================================
    s12 = prs.slides.add_slide(blank_layout)
    add_header(s12, "Sentiment Dynamics & Temporal Topic Trajectories", "Advanced Analytics", "Mohamed Magdi")
    
    # Left: Text card
    add_card(s12, Inches(0.8), Inches(1.6), Inches(5.2), Inches(5.3), "Key Analytical Revelations", [
        "The Science Sentiment Anomaly: Quantum Physics & Advanced Materials is the only cluster with negative mean polarity (-0.0282, 95% CI -0.0556 to -0.0009); Kruskal-Wallis H=1834.59, p<0.001, epsilon-squared=0.3054.",
        "Clean Energy Optimism: Grid Decarbonization & Clean Energy has the highest positive sentiment (+0.7868).",
        "AI & Biomedical: AI Infrastructure +0.5682; Clinical Medicine +0.5581; Markets/Politics/Regulation +0.3370.",
        "Trending: Reuters' Pct/Bank/Rate is rising (+14.95%, z=1.70); no synthetic topic clears the rising threshold (Grid +17.34%, z=0.87).",
        "Specificity: merged Markets/Politics cluster 0.290 (purity 0.563); four single-category clusters 0.732-0.756.",
        "Temporal Trajectories: stable at ~250 articles/month by construction; no synthetic event-spike claim is made.",
        "Held-Out Forecast (2024->2025): naive persistence beat the linear trend (macro MAE 10.03 vs 10.72) - an honest negative result on 24 monthly points.",
        "Dashboard modes: Historical = full selected lakehouse (6,000 synthetic or 10,712 Reuters) with stored LDA posteriors; Live = 521 RSS only; Combined = 6,521 or 11,233 with disjoint ART_/RSS_ IDs.",
        "10-section workspace: Overview, News Explorer, Topic Intelligence, Sentiment, Trends, Source Intelligence, Dataset & Growth, Model Performance, Data Quality, Live Monitoring; 21 configured views via Section View.",
        "Live label contract: term-overlap only when >=2 distinctive LDA terms score >=0.07; otherwise the publisher's World/Business/Technology section is kept as feed-category. 19 term-overlap + 502 feed-category, 0 Unassigned.",
        "Command Center: separate 3,510-row model-labelled sample (2,750 synthetic + 360 Reuters + 400 All the News 2.1 sample), 100% LDA+NMF coverage; 4,031 is that sample + 521, not the Combined mode."
    ], font_size=8)
    
    # Right: Embed Sentiment Boxplot
    img_path2 = "visualizations/topic_sentiment_distribution.png"
    if os.path.exists(img_path2):
        s12.shapes.add_picture(img_path2, Inches(6.3), Inches(1.6), width=Inches(6.2))
    else:
        add_card(s12, Inches(6.3), Inches(1.6), Inches(6.2), Inches(5.3), "Chart: Sentiment Distribution", ["Graphic file visualizations/topic_sentiment_distribution.png"])

    # =========================================================================
    # SLIDE 13: Scalability Benchmarks (Mazen Salem)
    # =========================================================================
    s13 = prs.slides.add_slide(blank_layout)
    add_header(s13, "System Benchmarks & Horizontal Scalability", "Performance Profiling", "Mazen Salem")
    add_card(s13, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "Execution Profiling (Measured)", [
        "Hadoop ecosystem stack (9 modules): 4.28 s, 0 failures.",
        "MapReduce Tokenization: 2,255 terms in ~2.5 s local streaming run.",
        "PySpark Pipeline (6,000 articles, LDA 20 iter + Stage 4b CV): 174.25 s.",
        "PySpark Pipeline (10,712 real Reuters articles + Stage 4b CV): 228.39 s.",
        "Parquet: 5.72 MB CSV -> 424.6 KB Parquet (92.58% reduction).",
        "MongoDB ingestion: 5,000 article documents + 40 publisher rollups (offline BSON export).",
        "Reproducibility: 250 tests (24 modules); Phase 2 Reuters 92.69% Acc / 0.8356 Macro-F1 / 0.9765 AUC + 5-model validation comparison + SHAP; historical 3-fold CV 92.57% Acc / 0.8411 Macro-F1; LDA CV 4.9332 / 7.2349.",
        "All the News 2.1: 55,872-row sample; 10 NMF topics; SGD logistic 81.96% test Acc / 0.8131 Macro-F1 / 0.5897 log-loss on 11,175 untouched rows; temporal holdout 75.68% / 0.7600; 5.73 GB one-text-lake project data.",
        "Live Structured Streaming: first batch 521 rows + 172 alerts; restart adds 0 rows; checkpoint retained; CI regenerates artifacts."
    ])
    add_card(s13, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "Horizontal Cluster Scaling", [
        "Measured single host: 174.25 s for 6K articles including Stage 4b CV (local[*], one host); pre-CV fit baseline 52.08 s.",
        "No multi-node cluster was provisioned. A labeled ideal 3.7x scale-out model puts a 4-node/16-core run at ~14 s and a 16-node/64-core run at ~3.5 s; these are projections, not measurements.",
        "Measured scale benchmark: 50,000 articles at 10,108 rows/s (45 MiB CSV -> 7.3 MiB Parquet).",
        "Linear projection (NOT measured) ~14 s for 143k and ~4.45 min for 2.7M articles. See docs/SCALABILITY_AND_KAGGLE.md.",
        "Parquet vs. CSV: indicative columnar-scan advantage (not a controlled benchmark) for analytical group-by rollups.",
        "Cost profile: single-host execution keeps the graded demo reproducible; production would need YARN capacity planning."
    ], highlight=True)

    # =========================================================================
    # SLIDE 14: Actionable Insights & "What Next?" (Mazen Salem)
    # =========================================================================
    s14 = prs.slides.add_slide(blank_layout)
    add_header(s14, "Actionable Insights: Managerial 'What Next?' Decisions", "Strategic Impact", "Mazen Salem")
    add_card(s14, Inches(0.8), Inches(1.6), Inches(3.7), Inches(5.3), "Action 1: Macro Risk Hedging", [
        "Target: Quantitative Hedge Funds & Risk Officers.",
        "Mechanism: Connect Spark LDA topic distributions directly to algorithmic trading models.",
        "Decision Rule: When 'Markets, Politics & Regulation' topic volume (which carries the antitrust/regulatory signal) exceeds 2 stdevs above its 30-day moving average, initiate automated tech sector hedge.",
        "Impact: 48-72 hour early warning on market-moving regulatory action."
    ])
    add_card(s14, Inches(4.8), Inches(1.6), Inches(3.7), Inches(5.3), "Action 2: Streaming Architecture", [
        "Target: Enterprise Data Engineering Teams.",
        "Mechanism: The RSS -> JSONL -> Spark Structured Streaming path is already running; add Kafka as the production source without changing the schema, watermark or idempotent-sink contract.",
        "Decision Rule: 10-second micro-batches, a separate live Parquet sink and checkpointed restart recovery; historical batch stays authoritative.",
        "Impact: Live topic/sentiment latency under 5 seconds with no double counting."
    ], highlight=True)
    add_card(s14, Inches(8.8), Inches(1.6), Inches(3.7), Inches(5.3), "Action 3: Editorial Gap Alerts", [
        "Target: Newsroom Chief Editors.",
        "Mechanism: Use MongoDB publisher analytics for competitor topic coverage monitoring.",
        "Decision Rule: Trigger alert when competitor volume in emerging tech outpaces organization by > 50%.",
        "Resource Rule: Reallocate 40 weekly review hours by volume x momentum x sentiment risk; synthetic Markets 15.28 h (baseline 15.91), Reuters Mln/Dlrs/Net 11.62 h (baseline 12.30).",
        "Impact: Optimizes reporting resource allocation and eliminates blind spots."
    ])

    # =========================================================================
    # SLIDE 15: Conclusion & Technical Defense (Omar Hani)
    # =========================================================================
    s15 = prs.slides.add_slide(blank_layout)
    add_header(s15, "Project Conclusion & Technical Defense Handoff", "Summary & Q&A Defense", "Omar Hani")
    add_card(s15, Inches(0.8), Inches(1.6), Inches(5.6), Inches(5.3), "10/10 Evaluation Rubric Summary + PDF Audit (self-assessed; instructor final)", [
        "1. Problem Definition & Scope (1/1): 5Vs, 4 stakeholders, spreadsheet limits.",
        "2. Dataset & Data Sources (1/1): 6K synthetic + 10.7K real Reuters full-text articles, 12 attributes.",
        "3. System Architecture (2/2): End-to-end HDFS -> YARN -> MapReduce/Spark -> Hive/HBase -> MongoDB/Parquet -> Streamlit.",
        "4. Data Processing Pipeline (2/2): Commented MapReduce + 7-stage PySpark + 9 orchestrated ecosystem modules covering 10 named technologies.",
        "5. Analytical Depth (2/2): Online LDA (k=6) + Stage 4b unsupervised 3-fold CV, CountVectorizer/TF-IDF, VADER sentiment, publisher cross-tabs, held-out forecast eval, leakage-safe Phase 2 evaluation (92.69% Reuters Acc / 0.8356 Macro-F1 on 1,887 untouched rows), historical Spark MLlib Pipeline + supervised 3-fold CV, 4 analytics layers and stats.",
        "6. Visualization (1/1): 14 unique 300-DPI charts, 10-section Historical/Live/Combined Streamlit workspace (21 configured views; 6K/10.7K historical, 521 live, combined; 0 unlabelled live rows), consolidated model-labelled Command Center (100% of 3,510 historical rows), two legacy redirects, 3 business actions.",
        "7. Teamwork & Defense (1/1): balanced 7-member speaking coverage, 18 slides, live demo + Cloudflare HTTPS tunnel (`scripts/start_cloudflare_tunnel.py`), 16 Q&A answers, 250 passing tests.",
        "Internal self-assessment (not an official grade): 9/9 requirement groups, 100/100 weighted coverage, Level 5/5 scale (docs/REQUIREMENTS_COMPLIANCE.md)."
    ], font_size=9)
    add_card(s15, Inches(6.8), Inches(1.6), Inches(5.7), Inches(5.3), "Live Demo & Technical Defense Ready", [
        "Live Demo Order (5 min):",
        "  1. Hadoop ecosystem stack (HDFS -> Hive -> HBase -> Pig -> Sqoop -> Flume -> Oozie -> ZooKeeper).",
        "  2. MapReduce streaming execution (mapper/reducer).",
        "  3. PySpark distributed pipeline execution & Parquet write.",
        "  4. MongoDB collection query & aggregation pipeline.",
        "  5. Streamlit 10-section exploration (21 configured views, across Historical -> Live -> Combined) + Dataset & Growth, Data Quality and Live Monitoring audit.",
        "Technical Q&A Defense Ready:",
        "  • Spark vs MapReduce trade-offs (disk streaming vs DAG).",
        "  • LDA k=6 engineering/interpretability choice & Online Variational Bayes (k sweep figure embedded).",
        "  • Why Hive/HBase/Pig over plain MapReduce; ZooKeeper election & locks.",
        "  • YARN memory scheduling & container contention.",
        "  • NoSQL vs Relational document modeling rationale."
    ], highlight=True)

    # =========================================================================
    # SPEAKER NOTES: one concise script per slide (18 slides)
    # =========================================================================
    speaker_notes = [
        "Slide 1 — Title and team. Welcome the panel, introduce The Distributed Insights Collective and each of the seven speakers. State the one-line thesis: a Hadoop + Spark + ML pipeline that turns 2.69M All the News articles and a genuine Reuters/live-RSS layer into traceable topic, sentiment and decision intelligence.",
        "Slide 2 — Problem and 5Vs. Explain why spreadsheets fail at 2.69M full-text articles, then map Volume, Velocity, Variety, Veracity and Value to the architecture. Clarify that the legacy 500,000-record cap applies only to the 17,058-row baseline, never to All the News 2.1.",
        "Slide 3 — Production-scale All the News 2.1. Walk the five-layer contract: raw 5.30 GB mirror preserved byte-for-byte, compact all-row audit, deduplicated metadata index, 55,872-row analytical sample and evidence JSON. Quote 2,688,878 raw rows, 138,643 duplicate flags, 2,550,235 kept, 570.35 s at 4,714 rows/s and 5.73 GB total with one full-text copy. Note the ~3.24 GB saving from removing duplicate text.",
        "Slide 4 — HDFS and YARN. Explain block storage, replication and the logical × replication invariant, then the YARN capacity plan. Emphasise that batch HDFS remains authoritative and the live RSS file source is explicitly not HDFS.",
        "Slide 5 — MapReduce. Show the mapper/reducer tokenisation and bigram flow and the local streaming execution evidence. Contrast disk-based MapReduce with Spark's in-memory DAG to set up the next slides.",
        "Slide 6 — Wider Hadoop ecosystem. Cover Hive, HBase, Pig, Sqoop, Flume, Oozie and ZooKeeper with the committed 9-module evidence. Point the panel to data/hadoop_ecosystem/hadoop_ecosystem_summary.json for exact metrics.",
        "Slide 7 — Spark and PySpark. Explain why the 2.55M-row aggregation and 40,000-feature classifier are load-bearing distributed work, not a pandas substitute. Mention --integrated-corpus and the Windows winutils fix.",
        "Slide 8 — Snappy Parquet lakehouse. Describe partitioning, columnar compression and why article text lives only in raw while the analytical sample joins text back by hash. Note the one-full-text-copy policy.",
        "Slide 9 — Feature engineering and TF-IDF. Walk CountVectorizer/TF-IDF, unigrams plus bigrams, vocabulary control and the leakage-safe split design (group-disjoint train, fit/validation selection, refit, one untouched test).",
        "Slide 10 — LDA topic modelling. Present the Stage-4b k sweep (3-12) and 3-fold unsupervised CV (4.9332 / 7.2349), then the 10 MiniBatchNMF topics used for All the News. Clarify that synthetic/Reuters use LDA posteriors and ATN uses NMF dominant-topic weights.",
        "Slide 11 — Reuters validation. Present the leakage-safe Phase 2 result: 0.9269 accuracy / 0.8356 macro-F1 / 0.9765 AUC on 1,887 group-disjoint test rows, the 5-model comparison and exact Linear SHAP. Explain why Reuters is the real-world generalisation check.",
        "Slide 12 — MongoDB document model. Explain polymorphic documents, the offline collection loader and why NoSQL suits nested article metadata better than a rigid relational schema.",
        "Slide 13 — MongoDB performance. Walk the indexes and aggregation pipelines, then the measured query improvements. Keep the message on serving-layer readiness rather than infrastructure trivia.",
        "Slide 14 — Visual analytics. Show topic volume and publisher coverage, including All the News publisher concentration (HHI 0.13273; Reuters 31.24%, NYT 9.38%, CNBC 8.85%). Explain the dashboard's 10 sections and 21 configured views.",
        "Slide 15 — Sentiment and temporal trajectories. Cover VADER distributions, the positive/neutral/negative split (62.08% / 1.98% / 35.93% on the ATN sample), monthly spikes and section shifts. Note the 2019-2020 temporal holdout drop (0.7568 / 0.7600, delta -0.0628) as disclosed distribution shift.",
        "Slide 16 — Benchmarks and scalability. Present the 50,000-row benchmark at 10,108 rows/s, the 250-test suite across 24 modules, the 2.57M-row integrated aggregates and the horizontal-scaling projection. State clearly that validation ran on one local multi-core host, not a production cluster.",
        "Slide 17 — Actionable insights. Connect the evidence to the three business actions, the 9 generated insights and the 40-hour/week review allocation. Stress that thresholds are computed from artifacts, not hand-tuned for the demo.",
        "Slide 18 — Conclusion and defense handoff. Summarise rubric coverage, restate the ATN classifier result (0.8196 / 0.8131 on 11,175 untouched rows), the 5.73 GB one-text-lake design and the 250-test evidence. Then hand off to the live demo: Hadoop stack, MapReduce, PySpark, MongoDB, Streamlit and the offline Command Center. Invite Q&A.",
    ]
    for slide_index, note in enumerate(speaker_notes):
        prs.slides[slide_index].notes_slide.notes_text_frame.text = note

    try:
        prs.save(output_pptx)
        print(f"[+] PowerPoint presentation successfully created: {output_pptx}")
    except PermissionError:
        alt_path = "presentation/News_Article_Analysis_Presentation_Updated.pptx"
        prs.save(alt_path)
        print(f"[!] Warning: {output_pptx} is currently locked (e.g. open in PowerPoint).")
        print(f"[+] Saved updated deck to: {alt_path}")
    print(f"[+] Total slides: {len(prs.slides)}")
    return output_pptx

if __name__ == "__main__":
    create_deck()
