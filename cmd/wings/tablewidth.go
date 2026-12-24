// Dynamic column width — labyrinth's render model, ported to wings' four
// tabwriter tables (`wings list`, `wings worker status`, `wings worker
// report`, `wings metrics list`): natural sizing first; when stdout is a
// real terminal and the natural table overflows it, the entire excess is
// cut from the single widest flex column, floored at 10, one character of
// breathing room, and `…` replaces the last visible rune where the cut
// happened. Piped or redirected output is never capped — pipes stay
// lossless. Only tabwriter tables get the cap: streaming faces (`wings
// log`, attach) are never wrapped, capped, or truncated.
package main

import (
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"unicode/utf8"

	"golang.org/x/term"
)

// terminalColumns reports stdout's column count through a real terminal
// probe — x/term's ioctl, not a ModeCharDevice stat, which /dev/null
// matches too. A var so the width pins can fake a narrow terminal. 0
// means uncapped: not a terminal, a failed size read, a zero width.
var terminalColumns = func() int {
	fd := int(os.Stdout.Fd())
	if !term.IsTerminal(fd) {
		return 0
	}
	w, _, err := term.GetSize(fd)
	if err != nil || w <= 0 {
		return 0
	}
	return w
}

// The flex column's floor — no squeeze shrinks it below this — and the
// inter-column padding the four tabwriters (NewWriter(…, 0, 4, 2, ' ', 0))
// add after every non-final cell.
const (
	flexMinWidth = 10
	tablePadding = 2
)

// flexTable buffers one tabwriter cell block — a header row plus its data
// rows — so the table's natural width is known before anything renders
// and the flex column can be capped against the terminal. Cells are plain
// strings; flush joins each row with tabs into the tabwriter, so rendered
// bytes are unchanged whenever no cap applies.
type flexTable struct {
	cols int
	flex []int
	rows [][]string
}

// newFlexTable builds a table of cols columns whose flex columns — the
// long free-text cells that may absorb a narrow terminal's squeeze — are
// the named indexes. The fixed columns (ids, statuses, numbers,
// durations) are never truncated.
func newFlexTable(cols int, flex ...int) *flexTable {
	return &flexTable{cols: cols, flex: flex}
}

// row appends one row's cells.
func (t *flexTable) row(cells ...string) {
	t.rows = append(t.rows, cells)
}

// flush caps the flex column when stdout is a real terminal too narrow
// for the natural table, then writes every row through the tabwriter.
func (t *flexTable) flush(w *tabwriter.Writer) {
	if term := terminalColumns(); term > 0 {
		t.capFlex(term)
	}
	for _, r := range t.rows {
		fmt.Fprintln(w, strings.Join(r, "\t"))
	}
}

// capFlex cuts the entire overflow from the single widest flex column:
// terminal is the column budget; the table's rendered width is its
// widest cells plus the padding between columns; the excess is that width
// minus the budget plus one character of breathing room. No proportional
// distribution, fixed columns are never touched, and nothing is capped
// when the table already fits. When even the floored column cannot absorb
// the excess, it still stops at the floor — an overflowing flex column
// beats truncating an id or a status.
func (t *flexTable) capFlex(terminal int) {
	if len(t.flex) == 0 {
		return
	}
	widths := make([]int, t.cols)
	for _, r := range t.rows {
		for i, c := range r {
			if i >= t.cols {
				break
			}
			if n := utf8.RuneCountInString(c); n > widths[i] {
				widths[i] = n
			}
		}
	}
	total := 0
	for i, wd := range widths {
		if i < t.cols-1 {
			wd += tablePadding
		}
		total += wd
	}
	if total <= terminal {
		return
	}
	// Over budget: the excess, plus one character of breathing room, all
	// comes off the single widest flex column.
	excess := total - terminal + 1
	wide := t.flex[0]
	for _, i := range t.flex[1:] {
		if widths[i] > widths[wide] {
			wide = i
		}
	}
	maxw := widths[wide] - excess
	if maxw < flexMinWidth {
		maxw = flexMinWidth
	}
	if maxw >= widths[wide] {
		return
	}
	for _, r := range t.rows {
		if wide < len(r) {
			r[wide] = truncateCell(r[wide], maxw)
		}
	}
}

// truncateCell cuts s to at most max runes — multi-byte runes count as
// one — replacing the last visible rune with `…` when the cut happens.
func truncateCell(s string, max int) string {
	if max <= 0 || utf8.RuneCountInString(s) <= max {
		return s
	}
	r := []rune(s)
	return string(r[:max-1]) + "…"
}
