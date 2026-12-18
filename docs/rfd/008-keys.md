# Keys

> Updated 2026-12-18: the Iceberg specification defines no order for
> uuid, and its implementations disagree, so this RFD now names the
> order icetray uses, bytewise unsigned, and says which writers it
> refuses.

## Problem

A lookup hashes its key to a bucket, narrows to files by exact key range,
and binary-searches a fence array (RFD 004). Every one of those steps
rests on which key types are allowed, how keys compare, which bytes the
hash sees, and how long a key may be. The Iceberg bucket transform takes
one source column, so the storage layer sees one key column, while the
most detailed workload shape surveyed keys its values by a
high-cardinality string or composite id
([workload archetypes, archetype A](../analysis/2026-09-09-workload-archetypes.md#archetype-a-batch-computed-per-user-vectors)).
Memory per key in the resident index grows with key length
([prototype findings, finding 2](../analysis/2026-09-10-prototype-findings.md#2-resident-index-size)),
and Parquet and Iceberg both leave key length unbounded
([prototype findings, finding 13](../analysis/2026-09-10-prototype-findings.md#13-key-length)).
If the writer's order or hash disagrees with the reader's in any way, a
present key turns into a miss.

## Decision

A table will have one key column of Iceberg type long, string, binary,
or uuid, with `fixed` columns served as binary; a composite key is the
caller's encoding into that column, and icetray moves its bytes in and
out unchanged; keys longer than a length cap are refused at load, and
keys longer than a lower advice threshold draw advice.

Comparison follows the type. Long keys compare numerically, string keys as
their UTF-8 bytes, binary and `fixed` keys bytewise, and uuid keys
bytewise unsigned over their sixteen big-endian bytes. The Iceberg
specification defines no order for uuid, and its implementations
disagree. iceberg-rust compares a uuid datum in that bytewise order, and
Parquet writes a `UUID` column's statistics under it. Iceberg Java orders
uuids as `java.util.UUID` does, comparing each 64-bit half as a signed
long. icetray reads files and statistics through iceberg-rust and
Parquet, so it takes their order. A file sorted under Java's comparator
reads as unsorted and is refused (RFD 007 (Serving tiers)). Uuid is its
own type rather than sixteen opaque bytes because its order is the one a
reader cannot assume, so the comparator is conformance-tested against
iceberg-rust's and Parquet's and never inferred. Each file's exact key
range and fence array (RFD 004 (Resident key-chunk index)) are built and
searched under that order, which is the order the writer sorted by.

Routing hashes the key with the Iceberg bucket transform's murmur3,
conformance-tested against the Iceberg library for every admitted type, so
a key is looked up in the bucket the writer assigned it.

Both thresholds are tiers under RFD 007 (Serving tiers). The cap is a
refusal because resident bytes per key scale with key length, and the
cap is what bounds the index. The lower threshold draws advice because
its price is memory, which none of RFD 007's penalties measure. Both
lengths are sizing judgments and may move with the measured bytes per
key. The code holds them as `MAX_KEY_BYTES` and `KEY_BYTES_ADVICE`, and
the optimal layout's [requirements](../table-layout.md#requirements)
list both, under `key_too_long` and `long_keys`.

icetray treats a key's value as opaque and relies only on its type and
order. The documented guidance, which icetray does not enforce, is to
encode composite keys with fixed-width fields, which keep distinct
composites from colliding and preserve field order under bytewise
comparison, or with length-prefixed fields, which prevent collisions only.
A client-side encoding helper waits for a second consumer that needs one. The
client contract, RFD 010 (Transport and client contract), carries a key as
one of three wire variants, and its bytes variant covers binary, `fixed`,
and uuid keys.

## Alternatives Considered

Multi-column keys, with the bucket transform on a leading column. Rejected
because the transform takes one source column, so a composite key is one
column at the storage layer regardless.

A composite-key encoding shipped in the client. Deferred until a second
consumer would otherwise write the same one.

A UUID rendered as text instead of a uuid or binary column. Rejected
because the same value costs a quarter more resident bytes per key as
thirty-six characters than as sixteen bytes
([key bytes by shape, results](../analysis/2026-09-10-key-bytes-by-shape.md#results)).

No length cap. Rejected because resident bytes per key scale with key
length
([prototype findings, finding 2](../analysis/2026-09-10-prototype-findings.md#2-resident-index-size)),
so an unbounded key means an unbounded index.

Refusing keys past the advice threshold. Rejected because such keys
serve at one GET per hit ([prototype findings, finding
13](../analysis/2026-09-10-prototype-findings.md#13-key-length)). Their
price is resident memory, which none of RFD 007's penalties measure, so
the finding is advice.

## Consequences

Long keys push a table toward the disk or bloom residency of RFD 017
(Residency tiers), because as bytes per key grow the resident key chunks
stop fitting the memory budget. The long-key advice is the early warning
of that drift. Shape matters as much as length. Sorted random bytes
barely compress, so a hashed 64-bit id costs several times a sequential
one, and a UUID as text costs more than the same UUID as sixteen bytes
([key bytes by shape,
results](../analysis/2026-09-10-key-bytes-by-shape.md#results)). Prefer
integers or binary to their text renderings, and put a composite key's
shared part first and its random part last.

The caller owns its encoding. A delimiter-joined key whose fields contain
the delimiter collides, and icetray cannot tell.

Two order assumptions rest on the writer: that strings sort as UTF-8 bytes
when keys are non-ASCII, and that a uuid column sorts bytewise unsigned,
as iceberg-rust's comparator does and Iceberg Java's does not
([prototype findings, what was not verified](../analysis/2026-09-10-prototype-findings.md#what-was-not-verified)).
A writer that sorts either one another way produces files that read as
unsorted, which is a refusal under RFD 007 (Serving tiers). A golden table
for each case is what turns the assumption into a checked fact.

One question is left to the table owner: whether a dataset's versions share
one table under a version prefix in the key or get one table each. A prefix
means one table to configure and follow, and one batch read can mix
versions, but every retained version's keys sit in one resident index and
retiring a version rewrites the table. Separate tables keep each version's
index and refresh independent and retire a version by dropping its
configuration, at the price of one more table to run per version.
