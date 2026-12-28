package app

import (
	"bytes"
	"context"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// Each table of jobs or runs has a column for the run type, and its heading, its rows and
// the cell shown while it is empty agree on the number of columns.
func TestPluginJobTablesShowTheRunType(t *testing.T) {
	var buf bytes.Buffer
	if err := Plugin("overview", "", "").Render(context.Background(), &buf); err != nil {
		t.Fatalf("render: %v", err)
	}
	page := buf.String()
	colspan := regexp.MustCompile(`colspan="(\d+)"`)

	for _, table := range []struct{ body, row, value string }{
		{"plugin-queue-jobs-table-body", "renderJobLink(queueItem.job_id)", "queueItem.run_type"},
		{"plugin-execution-jobs-table-body", "renderJobLink(executionJob.job_id)", "executionJob.run_type"},
		{"plugin-runs-success-body", "renderJobLink(run.job_id)", "run.run_type"},
		{"plugin-runs-error-body", "renderJobLink(errorRun.job_id)", "errorRun.run_type"},
	} {
		before, after, found := strings.Cut(page, `<tbody id="`+table.body+`">`)
		if !found {
			t.Fatalf("no table %s", table.body)
		}
		heading := before[strings.LastIndex(before, "<thead"):]
		columns := strings.Count(heading, "<th>")
		if !strings.Contains(heading, "<th>Run Type</th>") {
			t.Errorf("%s: no Run Type heading", table.body)
		}

		at := strings.Index(page, table.row)
		if at < 0 {
			t.Fatalf("%s: no row", table.body)
		}
		row := page[strings.LastIndex(page[:at], "'<tr>'"):]
		row = row[:strings.Index(row, "'</tr>'")]
		if !strings.Contains(row, "escapeHtml(textOrDash("+table.value+"))") {
			t.Errorf("%s: a row does not show %s", table.body, table.value)
		}
		if cells := strings.Count(row, "'<td"); cells != columns {
			t.Errorf("%s: %d cells in a row for %d headings", table.body, cells, columns)
		}

		script := page[strings.LastIndex(page[:at], "function render"):at]
		empty := append(colspan.FindAllStringSubmatch(after[:strings.Index(after, "</tbody>")], -1),
			colspan.FindAllStringSubmatch(script, -1)...)
		if len(empty) < 2 {
			t.Errorf("%s: want the first and the empty state, got %d", table.body, len(empty))
		}
		for _, match := range empty {
			if match[1] != strconv.Itoa(columns) {
				t.Errorf("%s: an empty table spans %s of %d columns", table.body, match[1], columns)
			}
		}
	}
	if !strings.Contains(page, "<strong>Run Type:</strong> ' + escapeHtml(textOrDash(job.run_type))") {
		t.Error("the job detail does not show the run type")
	}
}
