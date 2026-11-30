// parquetlab compares Parquet's column encodings on webhook delivery
// attempts, and archives the attempts log into a columnar file.
//
//	parquetlab bench   [-rows 100000 | -in attempts.mcol]   every encoding on every column
//	parquetlab archive [-o attempts.mcol] [-max 100000]     attempts topic -> column file
//	parquetlab cat     -in attempts.mcol -col endpoint      read one column, skip the rest
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/protobuf/proto"

	martinetv1 "github.com/90Ismail/martinet/gen/martinet/v1"
	"github.com/90Ismail/martinet/internal/eventlog"
	"github.com/90Ismail/martinet/internal/platform"
	"github.com/90Ismail/martinet/internal/topics"
	"github.com/90Ismail/martinet/parquet"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: parquetlab bench|archive|cat [flags]")
		os.Exit(2)
	}
	var err error
	switch cmd, args := os.Args[1], os.Args[2:]; cmd {
	case "bench":
		err = bench(args)
	case "archive":
		err = archive(args)
	case "cat":
		err = cat(args)
	default:
		err = fmt.Errorf("unknown command %q", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "parquetlab:", err)
		os.Exit(1)
	}
}

func bench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	rows := fs.Int("rows", 100_000, "synthetic attempts to generate")
	in := fs.String("in", "", "benchmark a column file from 'archive' instead")
	seed := fs.Uint64("seed", 1, "synthetic data seed")
	fs.Parse(args)

	var cols []parquet.Column
	if *in != "" {
		var err error
		if cols, err = readAll(*in); err != nil {
			return err
		}
	} else {
		cols = columns(synthetic(*rows, *seed))
	}
	n := max(len(cols[0].Ints), len(cols[0].Strings))
	fmt.Printf("%d attempts, %d columns (speeds are rows/µs; alloc is bytes per row)\n\n", n, len(cols))

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "column\tencoding\tsize\tvs PLAIN\tencode\tdecode\talloc\t")
	var winners []string
	for _, c := range cols {
		results := run(c)
		plain, best := results[0].size, 0
		for i, r := range results {
			if r.size < results[best].size {
				best = i
			}
		}
		for i, r := range results {
			name, mark := "", ""
			if i == 0 {
				name = c.Name
			}
			if i == best {
				mark = " *"
			}
			fmt.Fprintf(tw, "%s\t%s%s\t%s\t%.2fx\t%.0f\t%.0f\t%.1f\t\n", name, r.enc, mark, human(r.size),
				float64(plain)/float64(r.size), r.encRate, r.decRate, r.alloc)
		}
		fmt.Fprintln(tw, "\t\t\t\t\t\t\t")
		winners = append(winners, fmt.Sprintf("%-16s %s (%.1fx smaller than PLAIN)", c.Name, results[best].enc,
			float64(plain)/float64(results[best].size)))
	}
	tw.Flush()
	fmt.Println("smallest per column:")
	for _, w := range winners {
		fmt.Println("  " + w)
	}
	return nil
}

type result struct {
	enc              string
	size             int
	encRate, decRate float64 // rows per microsecond
	alloc            float64 // bytes allocated per row, encode + decode
}

func run(c parquet.Column) []result {
	var out []result
	add := func(name string, encode func() []byte, decode func([]byte) error) {
		b := encode()
		if err := decode(b); err != nil {
			panic(fmt.Sprintf("%s/%s does not round-trip: %v", c.Name, name, err))
		}
		n := float64(max(len(c.Ints), len(c.Strings)))
		encT, encA := measure(func() { encode() })
		decT, decA := measure(func() { _ = decode(b) })
		out = append(out, result{name, len(b), n / us(encT), n / us(decT), (encA + decA) / n})
	}
	if c.Strings != nil {
		for _, e := range parquet.StringEncodings {
			add(e.Name(), func() []byte { return e.Encode(nil, c.Strings) },
				func(b []byte) error { return check(e.Decode(b, len(c.Strings))) })
		}
	} else {
		for _, e := range parquet.IntEncodings {
			add(e.Name(), func() []byte { return e.Encode(nil, c.Ints) },
				func(b []byte) error { return check(e.Decode(b, len(c.Ints))) })
		}
	}
	return out
}

func check[T any](_ []T, err error) error { return err }

// measure runs f for at least 100ms and returns time and bytes allocated
// per call.
func measure(f func()) (time.Duration, float64) {
	f()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start, calls := time.Now(), 0
	for ; calls < 3 || time.Since(start) < 100*time.Millisecond; calls++ {
		f()
	}
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	return elapsed / time.Duration(calls), float64(after.TotalAlloc-before.TotalAlloc) / float64(calls)
}

func us(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }

func archive(args []string) error {
	fs := flag.NewFlagSet("archive", flag.ExitOnError)
	out := fs.String("o", "attempts.mcol", "column file to write")
	limit := fs.Int("max", 100_000, "stop after this many attempts")
	idle := fs.Duration("idle", 10*time.Second, "stop when no attempt arrives for this long")
	sorted := fs.Bool("sort", true, "sort rows by attempted_at_ms before writing")
	brokers := fs.String("brokers", platform.Env("KAFKA_BROKERS", "localhost:29092"), "Kafka brokers")
	fs.Parse(args)

	log := platform.Logger("parquetlab")
	group := fmt.Sprintf("parquetlab-%d", time.Now().UnixNano()) // a new group reads the topic from the start
	cons, err := eventlog.NewKafkaConsumer(strings.Split(*brokers, ","), group, log, topics.Attempts)
	if err != nil {
		return err
	}
	defer cons.Close()
	ctx, cancel := context.WithCancel(context.Background())
	timer := time.AfterFunc(*idle, cancel)
	var rows []*martinetv1.DeliveryAttempt
	err = cons.Run(ctx, func(_ context.Context, r eventlog.Record) error {
		timer.Reset(*idle)
		var a martinetv1.DeliveryAttempt
		if proto.Unmarshal(r.Value, &a) == nil && len(rows) < *limit {
			rows = append(rows, &a)
		}
		if len(rows) >= *limit {
			cancel()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return fmt.Errorf("no attempts on %q within %s: is the stack up ('make up') and has anything been published?", topics.Attempts, *idle)
	}
	// Kafka partitions by endpoint, so the log interleaves time; a writer
	// that sorts first gives DELTA_BINARY_PACKED a much easier job.
	if *sorted {
		slices.SortStableFunc(rows, func(a, b *martinetv1.DeliveryAttempt) int {
			return int(a.AttemptedAtMs - b.AttemptedAtMs)
		})
	}

	var buf bytes.Buffer
	metas, err := parquet.WriteFile(&buf, columns(rows))
	if err != nil {
		return err
	}
	if err := os.WriteFile(*out, buf.Bytes(), 0o644); err != nil {
		return err
	}
	var asProto int
	for _, a := range rows {
		asProto += proto.Size(a)
	}
	fmt.Printf("%d attempts -> %s: %s (the same rows as protobuf: %s)\n\n", len(rows), *out, human(buf.Len()), human(asProto))
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "column\tencoding\tsize")
	for _, m := range metas {
		fmt.Fprintf(tw, "%s\t%s\t%s\n", m.Name, m.Encoding, human(int(m.Size)))
	}
	return tw.Flush()
}

func cat(args []string) error {
	fs := flag.NewFlagSet("cat", flag.ExitOnError)
	in := fs.String("in", "attempts.mcol", "column file")
	col := fs.String("col", "endpoint", "column to read")
	n := fs.Int("n", 5, "values to print")
	fs.Parse(args)

	f, size, err := open(*in)
	if err != nil {
		return err
	}
	var values []string
	if ints, err := f.Ints(*col); err == nil {
		for _, v := range ints {
			values = append(values, fmt.Sprint(v))
		}
	} else if values, err = f.Strings(*col); err != nil {
		return err
	}
	for _, v := range values[:min(*n, len(values))] {
		fmt.Println(v)
	}
	fmt.Printf("... %d values; read %s of %s (%.1f%% of the file)\n", len(values), human(int(f.BytesRead)),
		human(int(size)), 100*float64(f.BytesRead)/float64(size))
	return nil
}

func open(path string) (*parquet.File, int64, error) {
	fh, err := os.Open(path)
	if err != nil {
		return nil, 0, err
	}
	st, err := fh.Stat()
	if err != nil {
		return nil, 0, err
	}
	f, err := parquet.OpenFile(fh, st.Size()) // the handle lives as long as the process
	return f, st.Size(), err
}

func readAll(path string) ([]parquet.Column, error) {
	f, _, err := open(path)
	if err != nil {
		return nil, err
	}
	cols := make([]parquet.Column, len(f.Columns))
	for i, m := range f.Columns {
		cols[i].Name = m.Name
		if m.Kind == "int" {
			cols[i].Ints, err = f.Ints(m.Name)
		} else {
			cols[i].Strings, err = f.Strings(m.Name)
		}
		if err != nil {
			return nil, err
		}
	}
	return cols, nil
}

func human(n int) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}
