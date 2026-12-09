package corepb

// What an update may write in one Badger transaction, for the updates whose size depends on the state they apply to: the postings of the
// Indexer, which rewrite the bitmap of every label value a new stream has, a bitmap that is as large as the unit's streams make it. Such an update
// adds up what it is about to write before it writes anything, and refuses the request (with the reason ReasonTooBig, changing nothing) when
// it is over the budget: the caller cuts the request in two and sends the halves. The budget is under the limits of Badger by a margin of
// 3 on entries and on bytes (a transaction takes about 104,000 entries and 10 MB), and a write is charged more than Badger charges for it (its
// key, its value, and 16 bytes against Badger's 12), so what an update that stays within it writes is at most a third of a transaction.
const (
	UpdateBudgetEntries = 30_000
	UpdateBudgetBytes   = 3 << 20
)

// ReasonTooBig is the reason of the InvalidRequest application error that an update answers with when its request, applied to the state it finds,
// would write more than the budget of an update. Nothing was changed. The caller sends the request in two parts.
const ReasonTooBig = "too_big"

// writeOverhead is what a write is charged beyond its key and its value: the 12 bytes that Badger counts, and 4 for the rounding of the estimates.
const writeOverhead = 16

// Budget is what is left of the budget of an update. The zero value has nothing; use NewBudget.
type Budget struct {
	entries, bytes int
}

// NewBudget returns the whole budget of an update.
func NewBudget() *Budget { return &Budget{entries: UpdateBudgetEntries, bytes: UpdateBudgetBytes} }

// Write is the cost in bytes of a write of a key and a value, that is, of a row with the table's id in front of its key.
func Write(key, value int) int { return key + value + writeOverhead }

// Take charges writes of entries rows that take bytes together (see Write), and says whether they fit. A charge that does not fit is not taken.
func (b *Budget) Take(entries, bytes int) bool {
	if entries > b.entries || bytes > b.bytes {
		return false
	}
	b.entries -= entries
	b.bytes -= bytes
	return true
}
