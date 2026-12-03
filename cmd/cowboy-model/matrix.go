package main

import "io"

// matrixRow is one line of a table with a column for each model.
type matrixRow struct {
	label string
	get   func(*Model) string
}

// printMatrix prints the rows for every model, one column each.
func printMatrix(w io.Writer, heads []string, ms []*Model, rows []matrixRow) {
	t := newTable(w)
	t.row(append([]string{""}, heads...)...)
	for _, r := range rows {
		cols := []string{r.label}
		for _, m := range ms {
			cols = append(cols, r.get(m))
		}
		t.row(cols...)
	}
	t.flush()
}
