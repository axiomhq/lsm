package lsm

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Options sizes the levels.
type Options struct {
	L0Trigger int // L0 files that start a compaction of level 0
	// Leveled picks leveled compaction (the default through v0.9.0, and
	// v0.9.0's picker): levels 1 and deeper are budgeted, LevelRatio
	// apart, a level over budget drains a run of files into the level
	// below before level 0 goes, and level 0 goes a key space at a time.
	// The default is tiered: every level below 0 is one sorted run,
	// newest first, and runs merge with each other by size (Pick), so a
	// byte is rewritten about log2 of the data over level 0's size times,
	// where a leveled level-0 job rewrites its spaces' share of level 1.
	Leveled    bool
	LevelRatio int64 // leveled: level n+1 holds LevelRatio × level n
	BaseBytes  int64 // leveled: level 1 target bytes
	// MaxRuns bounds a key space's sorted runs when tiered (0: 8): past it,
	// the adjacent runs with the fewest bytes merge.
	MaxRuns    int
	FileBytes  int64 // output file target
	BlockBytes int   // raw bytes a block closes at (DefaultBlockBytes when 0); a block never exceeds MaxTableBytes
	// Workers bounds the partitions one compaction merges at once: a job
	// is split by its overlap files' key ranges, and each range is an
	// independent merge (0: half the CPUs, at least one).
	Workers int
	// PartBytes, when positive, cuts a job's overlap further: each
	// partition is cut at block boundaries of its overlap files into
	// pieces of about PartBytes of them, at a group boundary where the
	// space has a Group policy, so a merge into one large file still runs
	// on Workers. Each piece writes files of its own.
	PartBytes int64
	// MaxTableAge bounds how long a write stays above the bottom level:
	// Pick compacts a file whose Oldest is older than this down a level
	// even when no size rule fires, so a delete or an overwrite reaches
	// the bottom, where the superseded versions are dropped, within about
	// MaxTableAge (0: never by age).
	MaxTableAge time.Duration
	// ReadAheadBytes is the window a compaction reads its input tables in:
	// a block miss reads the consecutive blocks up to this many bytes in
	// one Source.ReadAt, and the window after it is read while the merge
	// walks this one, so each input a merge reads holds up to two windows,
	// three at a window's edge (0: 1 MiB; negative: one block per read,
	// through Table.Cache).
	ReadAheadBytes int64
	// Uploads bounds the output files one compaction puts at once: a
	// merge hands a finished file to put and goes on with the next, and
	// waits only when Uploads puts are in flight, so a compaction holds up
	// to Workers files being written and Uploads being put. Compact returns
	// once every put has (0: Workers; negative: each merge waits for its
	// own put).
	Uploads int
	// Stream, when set, takes each compaction output file as it is
	// written instead of put taking it whole, so a merge holds a block of
	// its output, not a file: a file's put starts with its first block
	// and holds an Uploads slot until it returns. A body that fails to
	// read must leave no object Stream reports as stored.
	Stream StreamPutter
	// Spaces sets a key space's merge policy (tiered only), by its first
	// key byte; a space it does not name tiers by size.
	Spaces map[byte]SpacePolicy
	// Keep, when set, drops from a compaction's output every entry, as the
	// merge resolves it, for which it returns false: a caller copies part
	// of a version into new tables, as when an index splits in two. The
	// entry's bytes are valid only during the call.
	Keep func(Entry) bool
	// Rewrite, when set, gives each entry of a compaction's output its
	// value, or drops the entry when keep is false; an error ends the
	// compaction. It gets the entry as the merge resolves it, after Keep.
	// The merges call it at once, from up to Workers goroutines. The entry's
	// bytes are valid only during the call, and value must stay as it is
	// until the merge's next call. A caller drops the parts of a value that
	// its other records hide, which the merge cannot know. A file that a job
	// moves or leaves as it is does not pass through it.
	Rewrite func(Entry) (value []byte, keep bool, err error)
}

// SpacePolicy is one key space's merge policy.
type SpacePolicy struct {
	// WriteOnce: the space's keys are written once, each to a new key, so
	// runs hold disjoint keys and a merge of them reclaims only what was
	// deleted: every merge is bought for fewer runs per read. Such a space
	// trades the size rule's pairs for Fanout-way merges, and merges all
	// its runs into the oldest once their tombstones reach DeadRatio of
	// their puts (TableMeta.Deletes). An overwrite is not counted: it
	// stays correct, and is reclaimed by the next merge over it.
	WriteOnce bool
	// Fanout is the runs a write-once space merges at once (0: 8): the
	// newest Fanout adjacent runs within twice the newest's bytes merge
	// into the oldest of them, so a byte is rewritten about
	// log_Fanout(space bytes / level-0 bytes) times, and the space holds
	// up to Fanout-1 runs of each size.
	Fanout int
	// MaxRuns bounds the space's runs (0: Options.MaxRuns).
	MaxRuns int
	// Group, when set, is the length of the prefix of a key of the space
	// that names its group: a table block never holds two groups, nor a
	// group and another space's keys, so a group's entries in a table are
	// whole blocks a reader fetches exactly (Table.Span, BlockExtent).
	// Every table this Options builds keeps it (Flush, Compact,
	// BuildTableOptions). The cost is an index entry per group a table
	// holds.
	Group func(key []byte) int
	// FileBytes is the space's output file target (0: Options.FileBytes),
	// at most MaxTableBytes: a space of large values a reader reaches by
	// extent can keep few files, so a reader opens few.
	FileBytes int64
	// Raw stores every large value of the space as it is (a block of its
	// own, Table.Single), whatever zstd would save: a reader reads parts
	// of it by extent, a row of a vector page say, which a compressed
	// block forbids. A space of large values zstd halves (vectors whose
	// lanes are small integers) otherwise compresses, and a read of one
	// row of a value decodes the whole of it.
	Raw bool
	// DeadRatio is the tombstones per put in a write-once space's runs at
	// which all of them merge into the oldest, into the bottom, where a
	// tombstone and the put it shadows drop (0: never; MaxTableAge and the
	// Fanout merges reclaim alone). Each tombstone shadows one put, so 0.5
	// keeps a space within about twice its live bytes, and the merge costs
	// the space's bytes per DeadRatio of them reclaimed: under heavy churn
	// (a growing index whose splits delete a third of the blocks each
	// round) that is more than the pairs it replaces wrote. A tombstone
	// whose put a merge above the bottom dropped still counts, so 1 fires
	// when such tombstones pile up.
	DeadRatio float64
	// NoFilter gives a table that holds keys of this space alone a filter
	// of one block that holds every key, for a space read only by key
	// range, where the filter rules nothing out. A table that mixes spaces
	// keeps a filter over all its keys. Readers read either as before.
	NoFilter bool
	// Placed, when set, is told where the entries of the space a writer of
	// this Options writes land, a block at a time once it is written: seq
	// is the table's sequence (FileRef.Seq; 0 from BuildTableOptions,
	// WriteTableOptions and NewTableWriterOptions, whose caller numbers the
	// table), off and length the block's extent, which DecodeBlocks reads
	// with no index, and keys the space's keys in the block, in order. A
	// large value of a Raw space is a block of its own; in level 0 a block
	// may also hold other spaces' entries. Flush and Compact report every
	// entry they write, before the table is put, so a call that fails may
	// report tables that were never stored. Compact calls Placed from
	// Options.Workers goroutines at once; it must not retain keys or their
	// bytes.
	Placed func(seq uint64, off, length int64, keys [][]byte)
}

// DefaultOptions returns tiered compaction with 4 L0 files, 8 runs and
// 48 MiB files (leveled: ratio 10, 256 MiB L1).
func DefaultOptions() Options {
	return Options{L0Trigger: 4, MaxRuns: 8, LevelRatio: 10, BaseBytes: 256 << 20, FileBytes: 48 << 20, BlockBytes: DefaultBlockBytes}
}

// fileBytes is the output file target of space.
func (o Options) fileBytes(space byte) int64 {
	if b := o.Spaces[space].FileBytes; b > 0 {
		return min(b, MaxTableBytes)
	}
	return o.FileBytes
}

func (o Options) workers() int {
	if o.Workers > 0 {
		return o.Workers
	}
	return max(1, runtime.GOMAXPROCS(0)/2)
}

func (o Options) withDefaults() Options {
	d := DefaultOptions()
	if o.L0Trigger <= 0 {
		o.L0Trigger = d.L0Trigger
	}
	if o.MaxRuns <= 0 {
		o.MaxRuns = d.MaxRuns
	}
	if o.LevelRatio <= 1 {
		o.LevelRatio = d.LevelRatio
	}
	if o.BaseBytes <= 0 {
		o.BaseBytes = d.BaseBytes
	}
	if o.FileBytes <= 0 || o.FileBytes > MaxTableBytes {
		o.FileBytes = d.FileBytes
	}
	if o.BlockBytes <= 0 {
		o.BlockBytes = d.BlockBytes
	}
	if o.ReadAheadBytes == 0 {
		o.ReadAheadBytes = 1 << 20
	}
	if o.Uploads == 0 {
		o.Uploads = o.workers()
	}
	return o
}

// Putter stores one table and returns its object key. seq is the file's
// sequence: unique within one level of the version it joins, and no more.
// Two writers starting from one version hand out the same seqs (a Flush
// on head while a Compact runs on a snapshot, which Rebase then puts in
// one version at different levels; two Compacts of one job), so a key
// must not be seq alone when writers race: add the level and a writer
// id, or let the store name the object. FileRef.Key is a file's identity.
// Compact calls put from up to Options.Uploads goroutines at once
// (Workers when Uploads is negative); it must be safe for concurrent use
// unless that is 1. Like io.Writer, put must not retain data once it
// returns: a compaction whose puts are synchronous writes its next file
// into the same buffer. A put that runs beside the merge (Uploads not
// negative) gets a buffer no later file reuses.
type Putter func(ctx context.Context, level int, seq uint64, data []byte) (string, error)

// StreamPutter is a Putter that reads its table from body, which ends at
// the table's last byte or fails with the writer's error.
type StreamPutter func(ctx context.Context, level int, seq uint64, body io.Reader) (string, error)

// Flush writes sorted, unique entries as one level-0 file and returns the
// version holding it. Cost: the entries' own bytes once.
func Flush(ctx context.Context, v Version, entries []Entry, o Options, put Putter) (Version, FileRef, error) {
	o = o.withDefaults()
	w := NewTableWriterOptions(o)
	w.seq = v.NextSeq
	data, meta, err := buildTable(entries, w)
	if err != nil {
		return Version{}, FileRef{}, err
	}
	f, err := publish(ctx, 0, v.NextSeq, time.Now().Unix(), data, meta, put)
	if err != nil {
		return Version{}, FileRef{}, err
	}
	next, err := v.Apply(Edit{Add: map[int][]FileRef{0: {f}}})
	return next, f, err
}

func publish(ctx context.Context, level int, seq uint64, oldest int64, data []byte, meta TableMeta, put Putter) (FileRef, error) {
	key, err := put(ctx, level, seq, data)
	if err != nil {
		return FileRef{}, fmt.Errorf("lsm: put level %d seq %d: %w", level, seq, err)
	}
	return FileRef{Key: key, Seq: seq, Oldest: oldest, TableMeta: meta}, nil
}

// Job is one compaction: Inputs merged with Overlap from Level+1, written
// to Level+1. Inputs are newest first: level 0, or the files of Level,
// or (tiered) the files of the runs above Level+1 being merged into it.
// Bottom means no deeper level holds any of the inputs' key range, so
// tombstones can be dropped. NewRun (tiered, Level 0, no Overlap) makes
// the outputs a run of their own: each key space level 1 holds moves a
// level deeper, down to its first level without the space, so level 1 is
// free for them. The moved files are in the Edit's Del and in its Add
// below level 1 under their own keys; Add[Level+1] is the outputs alone.
type Job struct {
	Level   int
	Inputs  []FileRef
	Overlap []FileRef
	Bottom  bool
	NewRun  bool
}

func levelBytes(files []FileRef) int64 {
	var n int64
	for _, f := range files {
		n += f.Bytes
	}
	return n
}

func keyRange(files []FileRef) (lo, hi []byte) {
	for _, f := range files {
		if lo == nil || bytes.Compare(f.Min, lo) < 0 {
			lo = f.Min
		}
		if hi == nil || bytes.Compare(f.Max, hi) > 0 {
			hi = f.Max
		}
	}
	return lo, hi
}

// afterMax is the exclusive bound just past an inclusive Max.
func afterMax(key []byte) []byte { return append(bytes.Clone(key), 0) }

// receives reports whether any input may hold a key in [lo, hi] (hi
// exclusive unless incl; nil is unbounded), by the inputs' key-space
// ranges (FileRef.Spaces; the file's bounds when it has none): no read,
// and exact for the case it is for, a space whose new keys all sort past
// the file.
func receives(inputs []FileRef, lo, hi []byte, incl bool) bool {
	meets := func(first, last []byte) bool {
		if bytes.Compare(last, lo) < 0 {
			return false
		}
		if hi == nil {
			return true
		}
		c := bytes.Compare(first, hi)
		return c < 0 || incl && c == 0
	}
	for _, f := range inputs {
		if len(f.Spaces) == 0 {
			if meets(f.Min, f.Max) {
				return true
			}
			continue
		}
		for _, sp := range f.Spaces {
			if meets(sp.Min, sp.Max) {
				return true
			}
		}
	}
	return false
}

// spaceEnd is the first key past key's space (its first byte), nil past
// the last.
func spaceEnd(key []byte) []byte {
	if key[0] == 0xff {
		return nil
	}
	return []byte{key[0] + 1}
}

// Pick chooses the next compaction, or none: pickTiered unless
// Options.Leveled.
func Pick(v Version, o Options) (Job, bool) {
	o = o.withDefaults()
	if len(v.Levels) == 0 {
		return Job{}, false
	}
	if o.Leveled {
		return v.pickLeveled(o)
	}
	return v.pickTiered(o)
}

// pickLeveled is the leveled picker (v0.9.0). A level over its budget
// goes first, the one furthest over (bytes / budget): it moves the
// contiguous run of files with the least overlap below per byte, at least
// its excess (at least one file, at most BaseBytes), so a drain costs a
// few jobs and a level never grows past its budget by more than one job's
// push. Level 0 compacts when it holds L0Trigger files and every deeper
// level is within budget: each level-0 job then owes, before the next one,
// the deeper work its bytes cause, and level 1 holds about BaseBytes plus
// one level-0 job. Level 0 goes one key space at a time: the files of the
// oldest file's space (its first key byte), and every level-0 file whose
// range meets them, to closure, so no file left behind overlaps what moves
// down and the job rewrites only that space's share of level 1. Failing
// both, with MaxTableAge set, the shallowest file above the bottom level
// older than it compacts (level 0 whole, as its files overlap): its output
// keeps the age until it lands where tombstones drop, so the next picks
// carry it down. The bottom level is never picked by age, as it holds no
// tombstone and no shadowed version.
func (v Version) pickLeveled(o Options) (Job, bool) {
	over, excess, worst, budget := 0, int64(0), 1.0, o.BaseBytes
	for l := 1; l < len(v.Levels); l++ {
		n := levelBytes(v.Levels[l])
		if s := float64(n) / float64(budget); s > worst {
			over, excess, worst = l, n-budget, s
		}
		budget *= o.LevelRatio
	}
	if over > 0 {
		return v.job(over, v.drain(over, min(excess, o.BaseBytes)), o), true
	}
	if len(v.Levels[0]) >= o.L0Trigger {
		return v.job(0, v.spaceOfOldest(), o), true
	}
	if o.MaxTableAge <= 0 {
		return Job{}, false
	}
	cutoff := time.Now().Add(-o.MaxTableAge).Unix()
	// Level 0 always, then every level above the bottom.
	for l := range max(1, len(v.Levels)-1) {
		for _, f := range v.Levels[l] {
			if f.Oldest >= cutoff {
				continue
			}
			if l == 0 {
				return v.job(0, v.Levels[0], o), true
			}
			return v.job(l, []FileRef{f}, o), true
		}
	}
	return Job{}, false
}

// drain is the run of consecutive files of level l (1 or deeper) holding
// at least want bytes (one file at least) whose overlap in level l+1 is
// the fewest bytes per input byte; the first such run on a tie.
func (v Version) drain(l int, want int64) []FileRef {
	files := v.Levels[l]
	var below []FileRef
	if l+1 < len(v.Levels) {
		below = v.Levels[l+1]
	}
	sum := make([]int64, len(below)+1) // sum[i]: bytes of below[:i]
	for i, f := range below {
		sum[i+1] = sum[i] + f.Bytes
	}
	bi, bj, best := 0, len(files), -1.0
	var in int64
	j := 0 // files[i:j] is the run from i
	for i := range files {
		for j < len(files) && (j == i || in < want) {
			in += files[j].Bytes
			j++
		}
		if in < want && i > 0 {
			break // no later run reaches want
		}
		lo, hi := files[i].Min, afterMax(files[j-1].Max)
		a := firstReaching(below, lo)
		b := sort.Search(len(below), func(k int) bool { return bytes.Compare(below[k].Min, hi) >= 0 })
		if r := float64(sum[max(a, b)]-sum[a]) / float64(max(in, 1)); best < 0 || r < best {
			bi, bj, best = i, j, r
		}
		in -= files[i].Bytes
	}
	return files[bi:bj]
}

// spaceOfOldest is the level-0 files a level-0 job takes: the oldest
// file's key space and every file that meets the range taken so far,
// newest first. A file spanning spaces widens the range, so the job may
// take more than one space, and all of level 0 at worst.
func (v Version) spaceOfOldest() []FileRef {
	files := v.Levels[0]
	seed := files[len(files)-1].Min
	if len(seed) == 0 {
		return files
	}
	lo, hi := []byte{seed[0]}, spaceEnd(seed)
	in := make([]bool, len(files))
	for grew := true; grew; {
		grew = false
		for i, f := range files {
			if in[i] || !f.Overlaps(lo, hi) {
				continue
			}
			in[i], grew = true, true
			if bytes.Compare(f.Min, lo) < 0 {
				lo = f.Min
			}
			if hi != nil && bytes.Compare(f.Max, hi) >= 0 {
				hi = afterMax(f.Max)
			}
		}
	}
	var out []FileRef
	for i, f := range files {
		if in[i] {
			out = append(out, f)
		}
	}
	return out
}

// pickTiered treats each level below 0 as a sorted run, newest first, and
// each key space as its own stack of runs: a file below level 0 holds one
// space (compaction has always started a file per space, and only
// compaction writes below level 0), so the runs of one space
// merge without touching another's, and a job is bounded by a space's
// bytes, not the version's. A level may hold a space or not: a merge
// leaves the space empty in the levels of its newer runs.
//
//  1. Level 0 at L0Trigger files becomes a new run (Job.NewRun): it never
//     merges with a run, so a level-0 job costs level 0's bytes alone.
//  2. Size: in a space, the newest window of adjacent runs in which every
//     run is no bigger than the runs before it in the window put together
//     merges into its oldest run. Runs of equal size pair up like the bits
//     of a binary counter: a byte is merged about log2(space bytes /
//     level-0 bytes of the space) times, and a space holds about as many
//     runs.
//  3. Count: past MaxRuns runs in a space, the adjacent window of
//     runs-MaxRuns+1 of them with the fewest bytes merges.
//     A write-once space (Options.Spaces) merges its newest Fanout runs
//     of about one size in place of rule 2, counts to its own MaxRuns,
//     and merges every run into the oldest once its tombstones reach its
//     DeadRatio of its puts.
//  4. Age (MaxTableAge): an aged file in any run of a space but the oldest
//     merges its run and every older one into the oldest; an aged level-0
//     file (an idle version: an active one makes level 0 a new run first)
//     merges level 0 and every level into the deepest. Either way the
//     tombstones and shadowed versions it holds drop in one job.
//
// Of the merges rules 2 and 3 owe, the one with the fewest bytes runs
// first. A merge's Overlap is its oldest run's files, which partition it
// (Compact); the files of that run no newer key falls in stay where they
// are.
func (v Version) pickTiered(o Options) (Job, bool) {
	if len(v.Levels[0]) >= o.L0Trigger {
		return v.newRun(), true
	}
	type run struct {
		level                 int
		bytes, count, deletes int64
	}
	var spaces [256][]run // per space, the levels holding it, newest first
	for l := 1; l < len(v.Levels); l++ {
		for _, f := range v.Levels[l] {
			rs := spaces[f.Min[0]]
			if n := len(rs); n == 0 || rs[n-1].level != l {
				rs = append(rs, run{level: l})
			}
			r := &rs[len(rs)-1]
			r.bytes, r.count, r.deletes = r.bytes+f.Bytes, r.count+f.Count, r.deletes+f.Deletes
			spaces[f.Min[0]] = rs
		}
	}
	best, bestBytes := Job{}, int64(-1)
	owe := func(space int, rs []run) {
		var n int64
		levels := make([]int, len(rs))
		for i, r := range rs {
			n += r.bytes
			levels[i] = r.level
		}
		if bestBytes < 0 || n < bestBytes {
			best, bestBytes = v.mergeRuns(byte(space), levels, o), n
		}
	}
	for s, rs := range spaces {
		if p := o.Spaces[byte(s)]; p.WriteOnce {
			fan := max(2, cmp.Or(p.Fanout, 8))
			for i := 0; i+fan <= len(rs); i++ {
				k := i + 1
				for k < len(rs) && rs[k].bytes <= 2*rs[i].bytes {
					k++
				}
				if k-i >= fan {
					owe(s, rs[k-fan:k])
					break
				}
			}
			continue
		}
		for i := range rs {
			sum, k := rs[i].bytes, i
			for k+1 < len(rs) && rs[k+1].bytes <= sum {
				k++
				sum += rs[k].bytes
			}
			if k > i {
				owe(s, rs[i:k+1])
				break
			}
		}
	}
	if bestBytes < 0 {
		for s, rs := range spaces {
			p := o.Spaces[byte(s)]
			if p.WriteOnce && len(rs) > 1 {
				var count, deletes int64
				for _, r := range rs {
					count, deletes = count+r.count, deletes+r.deletes
				}
				if p.DeadRatio > 0 && deletes > 0 && float64(deletes) >= p.DeadRatio*float64(count-deletes) {
					owe(s, rs)
					continue
				}
			}
			maxRuns := cmp.Or(p.MaxRuns, o.MaxRuns)
			if len(rs) <= maxRuns {
				continue
			}
			w := len(rs) - maxRuns + 1
			win, winBytes := 0, int64(-1)
			for i := 0; i+w <= len(rs); i++ {
				var n int64
				for _, r := range rs[i : i+w] {
					n += r.bytes
				}
				if winBytes < 0 || n < winBytes {
					win, winBytes = i, n
				}
			}
			owe(s, rs[win:win+w])
		}
	}
	if bestBytes >= 0 {
		return best, true
	}
	if o.MaxTableAge <= 0 {
		return Job{}, false
	}
	cutoff := time.Now().Add(-o.MaxTableAge).Unix()
	if slices.ContainsFunc(v.Levels[0], func(f FileRef) bool { return f.Oldest < cutoff }) {
		return v.toBottom(o), true
	}
	for s, rs := range spaces {
		for i := 0; i+1 < len(rs); i++ {
			aged := slices.ContainsFunc(v.Levels[rs[i].level], func(f FileRef) bool { return f.Min[0] == byte(s) && f.Oldest < cutoff })
			if aged {
				levels := make([]int, 0, len(rs)-i)
				for _, r := range rs[i:] {
					levels = append(levels, r.level)
				}
				return v.mergeRuns(byte(s), levels, o), true
			}
		}
	}
	return Job{}, false
}

// toBottom is the job merging level 0 and every level but the deepest
// into the deepest, whole: a level-0 file is not one space's, and only
// whole levels keep a key's versions in order when they move.
func (v Version) toBottom(o Options) Job {
	d := len(v.Levels) - 1
	if d == 0 {
		return v.newRun()
	}
	return v.job(d-1, slices.Concat(v.Levels[:d]...), o)
}

// newRun is the job making level 0 a new run above every level.
func (v Version) newRun() Job {
	j := Job{Level: 0, Inputs: v.Levels[0], Bottom: true, NewRun: true}
	lo, hi := keyRange(j.Inputs)
	for l := 1; l < len(v.Levels); l++ {
		if len(v.overlapIn(l, lo, afterMax(hi))) > 0 {
			j.Bottom = false
			break
		}
	}
	return j
}

// mergeRuns is the job merging space's runs at levels (ascending, adjacent
// runs of the space) into the last of them.
func (v Version) mergeRuns(space byte, levels []int, o Options) Job {
	var inputs []FileRef
	for _, l := range levels[:len(levels)-1] {
		for _, f := range v.Levels[l] {
			if f.Min[0] == space {
				inputs = append(inputs, f)
			}
		}
	}
	return v.job(levels[len(levels)-1]-1, inputs, o)
}

// shift is the Edit part of a NewRun job over v: every space level 1
// holds moves a level deeper, from level 1 down to the first level
// without that space, so level 1 is empty and each space's runs keep
// their order.
func (v Version) shift() (del []string, add map[int][]FileRef) {
	add = map[int][]FileRef{}
	var moving [256]bool
	for l := 1; l < len(v.Levels); l++ {
		var held [256]bool
		for _, f := range v.Levels[l] {
			held[f.Min[0]] = true
		}
		anyMoving := false
		for s := range moving {
			moving[s] = held[s] && (l == 1 || moving[s])
			anyMoving = anyMoving || moving[s]
		}
		if !anyMoving {
			break
		}
		for _, f := range v.Levels[l] {
			if moving[f.Min[0]] {
				del = append(del, f.Key)
				add[l+1] = append(add[l+1], f)
			}
		}
	}
	return del, add
}

func (v Version) overlapIn(level int, lo, hi []byte) []FileRef {
	if level >= len(v.Levels) {
		return nil
	}
	var out []FileRef
	for _, f := range v.Levels[level] {
		if f.Overlaps(lo, hi) {
			out = append(out, f)
		}
	}
	return out
}

// job plans the compaction of inputs at level; o has its defaults filled.
func (v Version) job(level int, inputs []FileRef, o Options) Job {
	lo, hi := keyRange(inputs)
	hi = afterMax(hi)
	j := Job{Level: level, Inputs: inputs, Overlap: v.overlapIn(level+1, lo, hi), Bottom: true}
	// The level-below file just before the inputs joins when it is small:
	// Compact grows it with the input keys in the gap after it (a space
	// whose keys only append, lowest in the inputs' range, would otherwise
	// leave a small file behind every round).
	if level+1 < len(v.Levels) {
		below := v.Levels[level+1]
		if i := firstReaching(below, lo); i > 0 {
			if p := below[i-1]; p.Bytes < o.fileBytes(p.Max[0])/2 && p.Max[0] == lo[0] {
				j.Overlap = append([]FileRef{p}, j.Overlap...)
			}
		}
		// So does the small file just after the overlap, in its space: a
		// merge into a full file leaves its remainder there (touched).
		if n := len(j.Overlap); n > 0 {
			last := j.Overlap[n-1]
			k := sort.Search(len(below), func(i int) bool { return bytes.Compare(below[i].Min, last.Max) > 0 })
			if k < len(below) && o.small(below[k]) && below[k].Min[0] == last.Max[0] {
				j.Overlap = append(j.Overlap, below[k])
			}
		}
	}
	// Overlap widens the range that deeper levels must be clear of.
	lo, hi = keyRange(slices.Concat(inputs, j.Overlap))
	hi = afterMax(hi)
	for l := level + 2; l < len(v.Levels); l++ {
		if len(v.overlapIn(l, lo, hi)) > 0 {
			j.Bottom = false
			break
		}
	}
	return j
}

// Compact runs j: its inputs merged with its overlap, resolved, written as
// files of about FileBytes into Level+1, and returns the version with the
// inputs replaced (and, for a NewRun job, the levels it displaces moved a
// level deeper). The merge is partitioned by the overlap files' key
// ranges (and the gaps around them, which hold input keys alone), one
// independent merge per range run Workers at a time: a level-0 job whose
// files span every key space would otherwise rewrite all of level 1 in
// one serial pass. An overlap file no input key falls in stays where it
// is, unread and unwritten: a level-0 file spans every key space by its
// bounds, but a space whose keys only grow gains keys only past its last
// file, so bounds alone would rewrite them every round. Output files are
// unique by sequence within one compaction, so a partition publishes as it
// goes; the caller publishes the version, and a crash before that leaves
// only orphan objects. The returned Edit is the change from v (inputs and
// rewritten overlap deleted, outputs added), for a caller that publishes
// it over a newer version (Version.Rebase). On error the Edit's Add lists
// the files already published, orphans the caller may delete, and its
// NextSeq is the first sequence no output used. A retry reuses those
// seqs unless the version it starts from is past them: apply
// Edit{NextSeq: edit.NextSeq} to it first, never the failed Edit's Add.
func Compact(ctx context.Context, v Version, j Job, o Options, r Reader, put Putter) (Version, Edit, error) {
	o = o.withDefaults()
	all := j.Inputs
	var moved []FileRef
	if j.NewRun {
		j.Inputs, moved = sortedRuns(j.Inputs)
	}
	inputs := make([]named, len(j.Inputs))
	for i, f := range j.Inputs {
		t, err := r.Open(ctx, f)
		if err != nil {
			return Version{}, Edit{}, fmt.Errorf("lsm: open %s: %w", f.Key, err)
		}
		inputs[i] = named{f.Key, t}
	}
	var touched []FileRef
	overlaps := make([]*named, len(j.Overlap))
	rewrite := j.touched(o)
	for i, f := range j.Overlap {
		if !rewrite[i] {
			continue
		}
		t, err := r.Open(ctx, f)
		if err != nil {
			return Version{}, Edit{}, fmt.Errorf("lsm: open %s: %w", f.Key, err)
		}
		overlaps[i] = &named{f.Key, t}
		touched = append(touched, f)
	}
	var parts []partition
	if len(j.Overlap) == 0 {
		for _, p := range spaceParts(j.Inputs) {
			parts = append(parts, o.cutInputs(p, inputs)...)
		}
	} else {
		for _, p := range overlapParts(j.Overlap, overlaps, o) {
			parts = append(parts, o.cut(p)...)
		}
	}
	// The outputs' age: a bottom job drops every tombstone and shadowed
	// version, so its outputs are as new as the job; any other keeps the
	// oldest age it merged, for MaxTableAge to carry down.
	oldest := time.Now().Unix()
	if !j.Bottom {
		for _, f := range slices.Concat(j.Inputs, touched) {
			oldest = min(oldest, f.Oldest)
		}
	}
	// Partitions run o.workers() at a time, their puts o.Uploads at a time;
	// the first error cancels the rest.
	gctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	c := &compaction{o: o, j: j, r: r, put: put, inputs: inputs, oldest: oldest, outputs: make([][]*FileRef, len(parts)), cancel: cancel}
	if o.Uploads > 0 {
		c.uploads = make(chan struct{}, o.Uploads)
	}
	c.seq.Store(v.NextSeq)
	var wg sync.WaitGroup
	sem := make(chan struct{}, o.workers())
	for pi, p := range parts {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			if err := c.writePartition(gctx, pi, p); err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	c.puts.Wait()
	var added []FileRef
	for _, fs := range c.outputs {
		for _, f := range fs {
			if f.Key != "" { // "": its put failed or never ran
				added = append(added, *f)
			}
		}
	}
	published := Edit{Add: map[int][]FileRef{j.Level + 1: added}, NextSeq: c.seq.Load()}
	if err := context.Cause(gctx); err != nil {
		return Version{}, published, err
	}
	e := Edit{Add: map[int][]FileRef{j.Level + 1: append(added, moved...)}, NextSeq: published.NextSeq}
	for _, f := range all {
		e.Del = append(e.Del, f.Key)
	}
	for _, f := range touched {
		e.Del = append(e.Del, f.Key)
	}
	if j.NewRun {
		del, add := v.shift()
		e.Del = append(e.Del, del...)
		for l, fs := range add {
			e.Add[l] = fs
		}
	}
	next, err := v.Apply(e)
	if err != nil {
		return Version{}, published, fmt.Errorf("lsm: compaction of level %d: %w", j.Level, err)
	}
	return next, e, nil
}

// touches reports whether an input may write into overlap file i, by the
// inputs' key-space ranges (receives): a file no input key falls in stays
// where it is. A small file also takes its space's input keys in the gap
// after it, so a space's tail grows onto its last file until that file is
// half a file's size, instead of leaving one small file per round.
func (j Job) touches(i int, o Options) bool {
	f := j.Overlap[i]
	hi, incl := f.Max, true
	if f.Bytes < o.fileBytes(f.Max[0])/2 {
		hi, incl = spaceEnd(f.Max), false
		if i+1 < len(j.Overlap) && (hi == nil || bytes.Compare(j.Overlap[i+1].Min, hi) < 0) {
			hi = j.Overlap[i+1].Min
		}
	}
	return receives(j.Inputs, f.Min, hi, incl)
}

// touched is, per overlap file, whether the job reads and rewrites it: the
// files an input may write into (touches), and with them each small file
// (Options.small) next to one of them in the same space, so it merges into
// its neighbour's output instead of staying a file of its own. A merge
// writes full files and leaves its remainder as a small file, and without
// this each round of merges beside one would leave another.
func (j Job) touched(o Options) []bool {
	t := make([]bool, len(j.Overlap))
	for i := range j.Overlap {
		t[i] = j.touches(i, o)
	}
	absorb := func(i, next int) {
		f, g := j.Overlap[i], j.Overlap[next]
		if !t[i] && t[next] && o.small(f) && f.Min[0] == g.Min[0] {
			t[i] = true
		}
	}
	for i := 1; i < len(t); i++ {
		absorb(i, i-1)
	}
	for i := len(t) - 2; i >= 0; i-- {
		absorb(i, i+1)
	}
	return t
}

// small reports whether f holds one space and under half its file size: a
// compaction beside it rewrites it into its neighbour's output.
func (o Options) small(f FileRef) bool {
	return f.Min[0] == f.Max[0] && f.Bytes < o.fileBytes(f.Min[0])/2
}

// sortedRuns splits a new run's level-0 inputs into those to merge and
// those that move to level 1 as they are, unread and unwritten: the files
// of a space that each hold that space alone and do not overlap one
// another are a sorted run already. A file holding several spaces merges,
// and so does every file of its spaces.
func sortedRuns(inputs []FileRef) (merge, move []FileRef) {
	var mixed [256]bool
	bySpace := map[byte][]FileRef{}
	for _, f := range inputs {
		if f.Min[0] != f.Max[0] {
			for b := int(f.Min[0]); b <= int(f.Max[0]); b++ {
				mixed[b] = true
			}
			continue
		}
		bySpace[f.Min[0]] = append(bySpace[f.Min[0]], f)
	}
	disjoint := func(fs []FileRef) bool {
		fs = slices.Clone(fs)
		slices.SortFunc(fs, func(a, b FileRef) int { return bytes.Compare(a.Min, b.Min) })
		for i := 1; i < len(fs); i++ {
			if bytes.Compare(fs[i-1].Max, fs[i].Min) >= 0 {
				return false
			}
		}
		return true
	}
	for _, f := range inputs {
		if s := f.Min[0]; f.Max[0] == s && !mixed[s] && disjoint(bySpace[s]) {
			move = append(move, f)
		} else {
			merge = append(merge, f)
		}
	}
	return merge, move
}

// spaceParts is the partitions of a job with no overlap: one per key
// space the inputs hold, so a new run is written as wide as its spaces.
func spaceParts(inputs []FileRef) []partition {
	var spaces []byte
	for _, f := range inputs {
		if len(f.Spaces) == 0 {
			for b := int(f.Min[0]); b <= int(f.Max[0]); b++ {
				spaces = append(spaces, byte(b))
			}
		}
		for _, sp := range f.Spaces {
			spaces = append(spaces, sp.Space)
		}
	}
	slices.Sort(spaces)
	spaces = slices.Compact(spaces)
	parts := make([]partition, len(spaces))
	for i, b := range spaces {
		if i > 0 {
			parts[i].lo = []byte{b}
		}
		if i+1 < len(spaces) {
			parts[i].hi = []byte{spaces[i+1]}
		}
	}
	return parts
}

// overlapParts is the partitions of a job with overlap, in key order, each
// a run of consecutive touched overlap files (and the gaps around them,
// which hold input keys alone) worth about a file of overlap: enough
// files for the merge to run wide, never so many that every round leaves a
// smaller file behind; a small file joins the partition before it, so its
// keys follow that partition's remainder into one file. opened[i] is
// overlap[i] open, nil when untouched. An untouched file ends the partition
// before it and the next starts after it, so no output spans it.
func overlapParts(overlap []FileRef, opened []*named, o Options) []partition {
	var parts []partition
	var cur partition
	var curBytes int64
	for i, f := range overlap {
		if opened[i] == nil {
			cur.hi = f.Min
			parts = append(parts, cur)
			cur, curBytes = partition{lo: afterMax(f.Max)}, 0
			continue
		}
		if curBytes >= o.fileBytes(f.Min[0])/2 && !o.small(f) {
			cur.hi = f.Min
			parts = append(parts, cur)
			cur, curBytes = partition{lo: f.Min}, 0
		}
		cur.overlaps = append(cur.overlaps, opened[i])
		curBytes += f.Bytes
	}
	return append(parts, cur)
}

// cut is p in pieces of about o.PartBytes of its overlap files, cut at the
// first key of a block of one of them (and with the space's Group policy
// only where that block starts a group), or p alone. The overlap files are
// one run, in key order.
func (o Options) cut(p partition) []partition {
	if o.PartBytes <= 0 || len(p.overlaps) == 0 || len(p.overlaps[0].t.index) == 0 {
		return []partition{p}
	}
	group := o.Spaces[p.overlaps[0].t.index[0].first[0]].Group
	var out []partition
	lo, acc := p.lo, int64(0)
	var last []byte // the last key of the block before
	for _, n := range p.overlaps {
		for _, b := range n.t.index {
			next := b.first
			at := last != nil && acc >= o.PartBytes && (lo == nil || bytes.Compare(next, lo) > 0) && (p.hi == nil || bytes.Compare(next, p.hi) < 0)
			if at && group != nil {
				k, m := group(next), group(last)
				at = k != m || !bytes.Equal(next[:k], last[:m])
			}
			if at {
				out = append(out, partition{lo: lo, hi: next, overlaps: p.overlaps})
				lo, acc = next, 0
			}
			acc += b.length
			last = b.last
		}
	}
	return append(out, partition{lo: lo, hi: p.hi, overlaps: p.overlaps})
}

// cutInputs cuts a no-overlap partition p into pieces of about o.PartBytes of
// total input bytes using the largest input table's block boundaries in [lo, hi).
func (o Options) cutInputs(p partition, inputs []named) []partition {
	if o.PartBytes <= 0 || len(inputs) == 0 {
		return []partition{p}
	}
	var guide *named
	var guideBytes, totalBytes int64
	for i := range inputs {
		idx := inputs[i].t.index
		if len(idx) == 0 {
			continue
		}
		var inPart int64
		for _, b := range idx {
			if p.lo != nil && bytes.Compare(b.last, p.lo) < 0 {
				continue
			}
			if p.hi != nil && bytes.Compare(b.first, p.hi) >= 0 {
				break
			}
			inPart += b.length
		}
		totalBytes += inPart
		if inPart > guideBytes {
			guideBytes = inPart
			guide = &inputs[i]
		}
	}
	if guide == nil || totalBytes <= o.PartBytes {
		return []partition{p}
	}
	// Scale PartBytes to the guide table's share of totalBytes.
	step := max(o.PartBytes*guideBytes/totalBytes, 1)
	var out []partition
	lo, acc := p.lo, int64(0)
	var last []byte
	var group func([]byte) int
	for _, b := range guide.t.index {
		if p.lo != nil && bytes.Compare(b.last, p.lo) < 0 {
			continue
		}
		if p.hi != nil && bytes.Compare(b.first, p.hi) >= 0 {
			break
		}
		if group == nil && len(b.first) > 0 {
			group = o.Spaces[b.first[0]].Group
		}
		next := b.first
		at := last != nil && acc >= step && (lo == nil || bytes.Compare(next, lo) > 0) && (p.hi == nil || bytes.Compare(next, p.hi) < 0)
		if at && group != nil {
			k, m := group(next), group(last)
			at = k != m || !bytes.Equal(next[:k], last[:m])
		}
		if at {
			out = append(out, partition{lo: lo, hi: next})
			lo, acc = next, 0
		}
		acc += b.length
		last = b.last
	}
	return append(out, partition{lo: lo, hi: p.hi})
}

// partition is one independent merge of a compaction: the inputs and the
// touched overlap files in [lo, hi), written to its own output files.
type partition struct {
	lo, hi   []byte
	overlaps []*named
}

// compaction is the state Compact's partitions share.
type compaction struct {
	o       Options
	j       Job
	r       Reader
	put     Putter
	inputs  []named
	oldest  int64 // every output's FileRef.Oldest
	seq     atomic.Uint64
	outputs [][]*FileRef // per partition; only its own goroutine appends, its puts fill them
	cancel  context.CancelCauseFunc
	uploads chan struct{} // a slot per put in flight; nil: a merge puts its own files
	puts    sync.WaitGroup
}

// streamed is an output file being written to Options.Stream.
type streamed struct {
	pw   *io.PipeWriter
	meta chan TableMeta // the file's meta once written; closed unsent if writing failed
	put  chan error     // the put's result
}

// stream starts w's file as a Stream put, which fills the file's FileRef
// once both the put and the writer finished.
func (c *compaction) stream(ctx context.Context, pi int, w *TableWriter) (*streamed, error) {
	if c.uploads != nil {
		select {
		case c.uploads <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			<-c.uploads
			return nil, err
		}
	}
	pr, pw := io.Pipe()
	s := &streamed{pw: pw, meta: make(chan TableMeta, 1), put: make(chan error, 1)}
	w.sink = pw
	f := new(FileRef)
	c.outputs[pi] = append(c.outputs[pi], f)
	level, seq := c.j.Level+1, w.seq
	c.puts.Go(func() {
		if c.uploads != nil {
			defer func() { <-c.uploads }()
		}
		key, err := c.o.Stream(ctx, level, seq, pr)
		// A pipe write returns once read, so a writer still writing after
		// the put returned fails here, and its file is never named.
		pr.CloseWithError(cmp.Or(err, errors.New("lsm: put returned before its table ended")))
		meta, written := <-s.meta
		if err != nil {
			err = fmt.Errorf("lsm: put level %d seq %d: %w", level, seq, err)
			if written {
				c.cancel(err)
			}
		} else if written {
			*f = FileRef{Key: key, Seq: seq, Oldest: c.oldest, TableMeta: meta}
		}
		s.put <- err
	})
	return s, nil
}

// writePartition merges partition pi and hands its files to put as it goes.
func (c *compaction) writePartition(ctx context.Context, pi int, p partition) (err error) {
	its := make([]Iterator, 0, len(c.inputs)+len(p.overlaps))
	scans := make([]*namedIter, 0, cap(its))
	// A partition that fails part way returns only once its scans' reads
	// have: Compact never returns with a Source read still running.
	defer func() {
		for _, s := range scans {
			s.settle()
		}
	}()
	scan := func(t named) {
		s := &namedIter{t.t.scan(ctx, c.o.ReadAheadBytes, p.hi), t.key}
		scans = append(scans, s)
		its = append(its, Bound(s, nil, p.hi))
	}
	for i, t := range c.inputs {
		// An input past the partition would still read a block to seek.
		if c.j.Inputs[i].Overlaps(p.lo, p.hi) {
			scan(t)
		}
	}
	for _, t := range p.overlaps {
		scan(*t)
	}
	in := Resolve(NewMerge(its...), c.r.Merger, c.j.Bottom)
	var w *TableWriter
	var spare []byte   // a synchronous put's buffer, for the next file
	var open *streamed // w's Stream put
	defer func() {
		if open != nil { // a file left part written: its put must fail
			open.pw.CloseWithError(cmp.Or(err, errors.New("lsm: compaction ended mid-file")))
			close(open.meta)
		}
	}()
	finish := func() error {
		if w == nil {
			return nil
		}
		data, meta, err := w.Finish()
		if err != nil {
			return err
		}
		seq := w.seq
		w = nil
		if s := open; s != nil {
			open = nil
			s.pw.Close()
			s.meta <- meta
			close(s.meta)
			if c.uploads == nil {
				return <-s.put
			}
			return nil
		}
		if c.uploads != nil {
			select {
			case c.uploads <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			// A failed put cancels before it frees its slot: no put starts
			// after one failed.
			if err := ctx.Err(); err != nil {
				<-c.uploads
				return err
			}
		}
		f := new(FileRef)
		c.outputs[pi] = append(c.outputs[pi], f)
		up := func() (err error) {
			*f, err = publish(ctx, c.j.Level+1, seq, c.oldest, data, meta, c.put)
			return err
		}
		if c.uploads == nil {
			spare = data[:0]
			return up()
		}
		c.puts.Go(func() {
			defer func() { <-c.uploads }()
			if err := up(); err != nil {
				c.cancel(err)
			}
		})
		return nil
	}
	var space byte
	for ok := in.SeekGE(p.lo); ok; ok = in.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A key space starts a file: the next round's untouched check
		// (receives) can then leave a space no input writes to, where a
		// file shared with a busy space is rewritten with it.
		// A file closes before the entry that would take it past its
		// space's FileBytes (at most MaxTableBytes); every entry fits a
		// file of its own.
		e := Entry{Key: in.Key(), Kind: in.Kind(), Value: in.Value()}
		if c.o.Keep != nil && !c.o.Keep(e) {
			continue
		}
		if c.o.Rewrite != nil {
			value, keep, err := c.o.Rewrite(e)
			if err != nil {
				return err
			}
			if !keep {
				continue
			}
			e.Value = value
		}
		if w != nil && (e.Key[0] != space || !w.fits(e, c.o.fileBytes(space))) {
			if err := finish(); err != nil {
				return err
			}
		}
		if w == nil {
			w = NewTableWriterOptions(c.o)
			w.seq = c.seq.Add(1) - 1 // before its blocks, for Placed
			space = e.Key[0]
			if c.o.Stream != nil {
				if open, err = c.stream(ctx, pi, w); err != nil {
					return err
				}
			} else if w.out = spare; int64(cap(w.out)) < c.o.fileBytes(space) {
				// A file closes within its space's FileBytes: one
				// allocation per partition and space size when puts are
				// synchronous, never regrown.
				w.out = make([]byte, 0, c.o.fileBytes(space))
			}
			spare = nil
		}
		if err := w.Add(e); err != nil {
			return fmt.Errorf("lsm: level %d: %w", c.j.Level+1, err)
		}
	}
	if err := in.Err(); err != nil {
		return err
	}
	return finish()
}
