# دليل المناقشة النهائية بالمصري — MediaDB Engine (CSAI 302)

ده دليل سريع وبسيط يشرح **كل Milestone** عملنا فيه إيه، **علاقته بلابات الكورس**، وإزاي ترد على أي سؤال من الدكتور بثقة.

---

## الفكرة العامة في جملتين
**MediaDB Engine** هو **Database Engine حقيقي مبني من الصفر** بالـ Python Standard Library بس (من غير SQLite أو PostgreSQL أو MongoDB أو أي مكتبات خارجية). الداتا بتاعة الـ media (فيديوهات، صوتيات، إلخ) مجرد **workload** عشان نختبر بيه كل مكونات الـ DBMS الستة + الـ Bonus، وكلهم متوصلين في نفس السيستم (`MediaDatabase`).

---

## M1 — التخزين والـ Buffer Pool (`mediadb/storage.py`)
**علاقته بالكورس:** Lab 2 (`disk_manager.py`, `buffer_pool.py`, `replacers.py`, `row_store.py`, `column_store.py`).
- **عملنا إيه؟**
  - بنحفظ البيانات على الديسك في صفحات حجمها ثابت **4 KiB** (`MDP1` header + عدد السجلات + كل سجل length-prefixed JSON).
  - كل صف ليه عنوان ثابت `RecordID(page, slot)`.
  - بنينا **BufferPool** في الميموري بيدعم **FIFO** و **LRU** مع write-back للصفحات الـ dirty وعدادات `hits`, `misses`, `disk_reads`, `disk_writes`, `evictions`.
  - دعمنا طريقتين تخزين: **RowStore** (الصف كامل مع بعض) و **ColumnStore** (كل عمود في ملف لوحده).
- **سؤال متوقع:** *ليه الـ LRU أحسن من الـ FIFO؟*  
  لأن لو صفحة مشهورة (hot page) دخلت بدري، الـ FIFO هيطردها لمجرد إنها قديمة، إنما الـ LRU بيحافظ عليها طول ما إحنا بنقراها. (في قياسنا: LRU hit ratio `0.468` مقابل FIFO `0.446`.)

---

## M2 — الفهارس و Object Storage (`mediadb/indexes.py`, `mediadb/objects.py`)
**علاقته بالكورس:** Lab 3 (`object_storage`) و Lab 4 (`bplus_tree.py`, `lsm_tree.py`).
- **عملنا إيه؟**
  - **B+ Tree**: للقراءة والـ Range queries (`BETWEEN`)؛ الورق مترتب ومتوصل ببعضه (`next` pointer) وفيه node splits.
  - **LSM Tree**: للكتابة الكتير؛ بيكتب الأول في `memtable` في الميموري ولما تتملي بيعمل flush لملف مرتب على الديسك (`SSTable`) وبعدين compaction يدمجهم.
  - **قاعدة الاختيار (`choose_index`)**: لو نسبة القراءة ≥ 60% نختار B+ Tree، غير كده نختار LSM.
  - **ObjectStore**: بيخزن الملفات الكبيرة (binary blobs) بالـ **SHA-256 hash** بتاعها وفيه `Codec` hook للتشفير (الـ default `IdentityCodec` للتجربة بس — مش تشفير فعلي).
- **سؤال متوقع:** *هل مقارنة وقت بناء الـ B+ Tree والـ LSM عادلة؟*  
  لأ، وبنقولها بصراحة في التقرير: الـ B+ Tree في الميموري وبيتعمله rebuild وقت التشغيل، إنما الـ LSM بيكتب ملفات SSTable حقيقية على الديسك.

---

## M3 — محرك الاستعلامات والـ Optimizer (`mediadb/query.py`)
**علاقته بالكورس:** Lab 5 (`orm_demo.py`, `executors.py`) و Lab 6 (`optimizer.py`).
- **عملنا إيه؟**
  - **ORM + Safe SQL**: `MediaSession` بأدوار (`viewer`, `analyst`, `admin`) + parser بيستخدم parameters (`:id`) وبيرفض أي SQL injection (`;`, `--`, `/* */`).
  - **Volcano vs Vectorized**: نفذنا صف-بصف (`Scan → Filter → Project`) ودفعات (`VectorScan → VectorFilter → VectorProject`) ونتايجهم متطابقة 100%.
  - **3 Join Algorithms**: `Nested Loop`, `Hash Join`, `Sort-Merge`. الـ Hash Join طلع أسرع **~5 مرات** من الـ Nested Loop.
  - **Cost-Based Optimizer + Visualization**: نفس نموذج Lab 6 (بنحسب selectivity من MCV و histogram)، نختار `SeqScan` أو `IndexScan` ونطبع الخطة كشجرة ASCII.
  - **TPC-H Subset**: نفذنا `Q1`, `Q3`, `Q6` واتحققنا منهم ضد reference oracle مستقل.
- **سؤال متوقع:** *ليه الـ Vectorized مكنش أسرع من الـ Volcano هنا؟*  
  لأننا مستخدمين Python صافي من غير NumPy/SIMD، فتكلفة تقسيم الـ lists في كل batch بتغلب التوفير في استدعاءات الـ iterator على بيانات صغيرة.

---

## M4 — المعاملات والـ Recovery (`mediadb/transactions.py` + `database.py`)
**علاقته بالكورس:** Lab 7 (`mvcc.py`, `deadlock_demo.py`) و Lab 8 (`aries.py`).
- **عملنا إيه؟**
  - **MVCC** بـ 3 مستويات عزل:
    - `READ_COMMITTED`: يشوف آخر حاجة committed وقت القراءة (مفيش dirty read).
    - `REPEATABLE_READ`: Snapshot ثابت وقت `begin()` + **first-committer-wins** يمنع lost updates.
    - `SERIALIZABLE`: بيزود فحص الـ read-set عشان يمنع الـ **write skew**.
  - **LockManager + Deadlock Detection**: أقفال `S`/`X` و Wait-for Graph بندور فيها على cycles بـ DFS ونلغي أحدث transaction (`victim`).
  - **WAL + ARIES**: سياسة **steal / no-force** مع سجل دائم `wal.jsonl` + `AuditLog` بـ SHA-256 hash chain. بعد الـ crash بنشغل **Analysis → Redo → Undo + CLRs**.
  - **التكامل الحقيقي**: `db.tx_commit()` و `db.tx_recover()` بيعملوا `_materialize_records()` يحدّثوا `RowStore` و `ColumnStore` و كل الـ Indexes (`B+` و `LSM`). وبعد ما نقفل الداتابيز ونفتحها تاني، `db.select()` و `db.sql()` و `db.query_safe()` بيشوفوا النتيجة الصح.
- **سؤال متوقع:** *ليه فصلتوا `locking=False` عن `locking=True` في `tx_begin()`؟*  
  عشان الـ optimistic MVCC (`first-committer-wins`) بيسمح لاتنين transactions يعدّلوا في snapshot من غير ما يوقفوا بعض، وبعدين اللي ييجي يعمل commit تاني ياخد `WriteConflict`. إنما الـ pessimistic Strict 2PL (`locking=True`) بيمسك lock ويمنع التاني وقت الكتابة.

---

## M5 — الطبقة الموزعة والـ Vector Baseline (`mediadb/distributed.py`)
**علاقته بالكورس:** Lab 9 (`partitioning.py`, `raft.py`, `two_phase_commit.py`, `vector_search.py`).
- **عملنا إيه؟**
  - **Sharding & Replication**: `Range`, `Hash`, و `ConsistentHashRing` بـ virtual nodes و `preference_list`. لما ضفنا shard خامس، الـ Consistent Hashing نقل **17.35%** بس من المفاتيح مقابل **79.9%** في الـ hash mod.
  - **Raft**: Terms, `RequestVote` بشرط up-to-date log, `AppendEntries`, majority commit, leader lease reads, و partition/heal. ضامنين `election_safety`.
  - **Real Shard 2PC**: بنينا `MediaDBShardParticipant` بيربط Two-Phase Commit بـ `MediaDatabase` حقيقية على الديسك (مش مجرد dict!)، مع `2pc_participant.jsonl` دائم و presumed abort و restart replay.
  - **Exact Vector Search Baseline**: بحث دقيق `cosine` و `euclidean` متطابق تمامًا مع brute-force scan.
- **سؤال متوقع:** *إيه حدود الـ simulation في Raft و 2PC؟*  
  الرسائل بين الـ nodes بتتم in-process (مش TCP sockets)، وحالة Raft مش بتتحفظ على الديسك، و2PC لو الـ coordinator وقع قبل القرار الـ participants بيفضلوا ماسكين الـ locks لحد ما يرجع. ده متوثق بصراحة في التقرير.

---

## M6 — التكامل النهائي (`run_all.py`, `demo.py`, `docs/FINAL_REPORT.md`)
- كل حاجة متجمعة في `MediaDatabase` واحدة.
- `python3 run_all.py`: يشغّل كل التستات + كل البنشماركات (5 runs) + الـ E2E demo.
- `python3 demo.py`: قائمة تفاعلية تشرح كل milestone لايف قدام الدكتور.

---

## Bonus (M7) — Embeddings, IVF ANN & Hybrid Search (`mediadb/ann.py`)
**علاقته بالكورس:** Lab 9 (`IVFIndex` في `vector_search.py`) + PDF صفحة 6 و 12.
- **عملنا إيه؟**
  - **Embedding pipeline (`mediadb-hash-ngram-v1`)**: بنحوّل نص السجل لـ vector ثابت الطول ومعمول له L2-normalization بطريقة deterministic ومن غير تحميل موديلات خارجية. وبنقيس **وقت الـ embedding لوحده** منفصل عن **وقت البحث**.
  - **IVFIndex (ANN)**: بيقسم الـ vectors لـ `nlist` clusters بـ spherical k-means؛ وقت البحث بيزور أقرب `nprobe` clusters بس بدل ما يلف على الكل.
  - **Hybrid Search**: بنفلتر بشروط SQL (`category='ai' AND size_bytes >= 5000`) + نرتّب بالـ cosine similarity في نفس الـ interface (`db.hybrid_search(...)`).
  - **تحديثات و persistence**: محفوظ في `ivf_index.json` وبيتحدث تلقائيًا لما `tx_commit` أو `tx_recover` يغيّر البيانات.
  - **تقييم Recall@k مقابل Exact**: بنجرّب `nprobe = 1, 2, 4, 8` و `k = 5, 10` ونقارن `Recall@k`, `latency`, `QPS`, `index build time`, `size (bytes)`, وعدد الـ distance computations.

---

## أوامر العرض قدام الدكتور
```bash
python3 demo.py        # قائمة تفاعلية تعرض M1..M6 + Bonus + Run All
python3 run_all.py     # يشغل كل التستات والبنشماركات والـ E2E demo مرة واحدة
```
