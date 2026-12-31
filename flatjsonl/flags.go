package flatjsonl

import (
	"database/sql"
	"flag"
	"fmt"
	"path"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/oschwald/maxminddb-golang"
	"github.com/vearutop/netrie"
)

// Flags contains command-line flags.
type Flags struct {
	Verbosity        int
	ProgressInterval time.Duration
	InPlace          bool
	Input            string
	Output           string

	CSV     string
	CSVNull string

	Parquet            string
	ParquetCompression string

	DuckDB string

	SQLite         string
	SQLiteInstance *sql.DB
	SQLiteCLI      bool
	SQLMaxCols     int
	SQLTable       string

	PGDump string

	Raw      string
	RawDelim string

	MaxLines            int
	OffsetLines         int
	MaxLinesKeys        int
	FieldLimit          int
	ChildrenLimitObject int
	ChildrenLimitArray  int
	KeyLimit            int
	BufSize             int

	Config            string
	GetKey            string
	ReplaceKeys       bool
	StripKeys         bool
	ExtractStrings    bool
	SkipZeroCols      bool
	AddSequence       bool
	MatchLinePrefix   string
	CaseSensitiveKeys bool

	ShowKeysFlat   bool
	ShowKeysHier   bool
	ShowKeysInfo   bool
	ShowKeysConfig bool
	ShowJSONSchema bool

	Concurrency int
	MemLimit    int
}

// Register registers command-line flags.
func (f *Flags) Register() {
	f.ChildrenLimitObject = 100
	f.ChildrenLimitArray = 10

	flag.StringVar(&f.Input, "input", "", "Input from JSONL files, comma-separated.")
	flag.StringVar(&f.Output, "output", "", "Output to a file (default <input>.csv).")
	flag.StringVar(&f.CSV, "csv", "", "Output to CSV file (gzip encoded if ends with .gz).")
	flag.StringVar(&f.CSVNull, "csv-null", "", "Render NULL/ABSENT values as this string in CSV output and DuckDB CLI CSV import; empty keeps blank fields.")
	flag.StringVar(&f.Parquet, "parquet", "", "Output to Parquet file.")
	flag.StringVar(&f.ParquetCompression, "parquet-compression", "snappy",
		"Parquet column compression: snappy, zstd, gzip, none.")
	flag.StringVar(&f.DuckDB, "duck-db", "", "Output to DuckDB database file via DuckDB CLI.")

	flag.StringVar(&f.SQLite, "sqlite", "", "Output to SQLite file.")
	flag.BoolVar(&f.SQLiteCLI, "sqlite3-cli", false, "Use SQLite3 CLI to import via CSV.")
	flag.IntVar(&f.SQLMaxCols, "sql-max-cols", 2000, "Maximum columns in single SQL table.")
	flag.StringVar(&f.SQLTable, "sql-table", "flatjsonl", "Table name.")
	flag.StringVar(&f.PGDump, "pg-dump", "", "Output to PostgreSQL dump file.")

	flag.StringVar(&f.Raw, "raw", "", "Output to RAW file (column values are written as is without escaping, gzip encoded if ends with .gz).")
	flag.StringVar(&f.RawDelim, "raw-delim", "", "RAW file column delimiter.")

	flag.IntVar(&f.Verbosity, "verbosity", 1, "Show progress in STDERR, 0 disables status, 2 adds more metrics.")
	flag.DurationVar(&f.ProgressInterval, "progress-interval", 5*time.Second, "Progress update interval.")

	flag.BoolVar(&f.InPlace, "i", false, "Print progress in place (rewrite status line), only effective if STDERR is a terminal.")

	flag.BoolVar(&f.ReplaceKeys, "replace-keys", false, "Use unique tail segment converted to snake_case as key.")
	flag.BoolVar(&f.StripKeys, "strip-keys", false, "Trim leading whitespaces from the key, then cut key after the next whitespace.")
	flag.BoolVar(&f.ExtractStrings, "extract-strings", false, "Check string values for JSON content and extract when available.")
	flag.StringVar(&f.GetKey, "get-key", "", "Add a single key to list of included keys.")
	flag.StringVar(&f.Config, "config", "", "Configuration JSON value, path to JSON5 or YAML file.")
	flag.BoolVar(&f.ShowKeysFlat, "show-keys-flat", false, "Show all available keys as flat list.")
	flag.BoolVar(&f.ShowKeysHier, "show-keys-hier", false, "Show all available keys as hierarchy.")
	flag.BoolVar(&f.ShowKeysInfo, "show-keys-info", false, "Show keys, their replaces and types.")
	flag.BoolVar(&f.ShowKeysConfig, "show-keys-config", false, "Print a reusable JSON configuration with the selected keys.")
	flag.BoolVar(&f.ShowJSONSchema, "show-json-schema", false, "Show hierarchy as JSON schema.")
	flag.BoolVar(&f.SkipZeroCols, "skip-zero-cols", false, "Skip columns with zero values.")
	flag.BoolVar(&f.AddSequence, "add-sequence", false, "Add auto incremented sequence number.")
	flag.BoolVar(&f.CaseSensitiveKeys, "case-sensitive-keys", false, "Use case-sensitive keys (can fail for SQLite).")
	flag.StringVar(&f.MatchLinePrefix, "match-line-prefix", "", "Regular expression to capture parts of line prefix (preceding JSON).")
	flag.IntVar(&f.MaxLines, "max-lines", 0, "Max number of lines to process.")
	flag.IntVar(&f.OffsetLines, "offset-lines", 0, "Skip a number of first lines.")
	flag.IntVar(&f.MaxLinesKeys, "max-lines-keys", 0, "Max number of lines to process when scanning keys.")
	flag.IntVar(&f.FieldLimit, "field-limit", 0, "Max length of field value, exceeding tail is truncated, 0 for unlimited.")
	flag.Func("children-limit", "Max number of unique child keys, keep JSON is enabled for high cardinality parent, 0 for unlimited, comma-separated for <object>,<array>, default 100,10.", func(s string) error {
		v := strings.Split(s, ",")

		o, err := strconv.Atoi(v[0])
		if err != nil {
			return err
		}

		f.ChildrenLimitObject = o
		f.ChildrenLimitArray = o

		if len(v) > 1 {
			a, err := strconv.Atoi(v[1])
			if err != nil {
				return err
			}

			f.ChildrenLimitArray = a
		}

		return nil
	})
	flag.IntVar(&f.KeyLimit, "key-limit", 0, "Max length of key, exceeding tail is truncated, 0 for unlimited.")
	flag.IntVar(&f.BufSize, "buf-size", 1e7, "Buffer size (max length of file line) in bytes.")

	flag.IntVar(&f.Concurrency, "concurrency", 2*runtime.NumCPU(), "Number of concurrent routines in reader.")
	flag.IntVar(&f.MemLimit, "mem-limit", 1000, "Heap in use soft limit, in MB.")

	flag.Func("geo-ip-db", "MaxMind GeoIP db file for GEOIP extractor, you can provide multiple files", f.LoadGeoIPDB)
	flag.Func("netrie-db", "Netrie db file for NETIP extractor, you can provide multiple files", f.LoadNetrieDB)
}

// LoadGeoIPDB loads a GeoIP database from the specified file.
func (f *Flags) LoadGeoIPDB(fn string) error {
	db, err := maxminddb.Open(fn)
	if err != nil {
		return fmt.Errorf("open MaxMind DB %q: %w", fn, err)
	}

	geoIPDatabases = append(geoIPDatabases, db)

	return nil
}

// LoadNetrieDB loads a netrie database.
func (f *Flags) LoadNetrieDB(fn string) error {
	db, err := netrie.LoadFromFile(fn)
	if err != nil {
		return fmt.Errorf("open Netrie DB %q: %w", fn, err)
	}

	name := path.Base(fn)
	name = strings.TrimSuffix(name, path.Ext(name))

	netrieDatabases[name] = db

	return nil
}

// Parse parses and prepares command-line flags.
func (f *Flags) Parse() {
	flag.Parse()

	if f.Output == "" && !f.ShowKeysHier && !f.ShowKeysFlat && !f.ShowKeysInfo && !f.ShowKeysConfig && !f.ShowJSONSchema {
		inputs := f.Inputs()

		if len(inputs) > 0 && f.CSV == "" && f.Parquet == "" && f.DuckDB == "" && f.SQLite == "" && f.Raw == "" && f.PGDump == "" {
			f.Output = inputs[0].FileName + ".csv"
		}
	}

	f.PrepareOutput()
}

// PrepareOutput parses output flag.
func (f *Flags) PrepareOutput() {
	if f.Output == "" {
		return
	}

	for _, output := range strings.Split(f.Output, ",") {
		outputLow := strings.ToLower(output)

		if strings.HasSuffix(outputLow, ".csv") ||
			strings.HasSuffix(outputLow, ".csv.gz") ||
			strings.HasSuffix(outputLow, ".csv.zst") {
			if f.CSV != "" {
				println("CSV output is already enabled, skipping", output)

				continue
			}

			f.CSV = output

			continue
		}

		if strings.HasSuffix(outputLow, ".parquet") {
			if f.Parquet != "" {
				println("Parquet output is already enabled, skipping", output)

				continue
			}

			f.Parquet = output

			continue
		}

		if strings.HasSuffix(outputLow, ".duckdb") {
			if f.DuckDB != "" {
				println("DuckDB output is already enabled, skipping", output)

				continue
			}

			f.DuckDB = output

			continue
		}

		if strings.HasSuffix(outputLow, ".raw") ||
			strings.HasSuffix(outputLow, ".raw.gz") ||
			strings.HasSuffix(outputLow, ".raw.zst") {
			if f.Raw != "" {
				println("RAW output is already enabled, skipping", output)

				continue
			}

			f.Raw = output

			continue
		}

		if strings.HasSuffix(outputLow, ".sqlite") {
			if f.SQLite != "" {
				println("SQLite output is already enabled, skipping", output)

				continue
			}

			f.SQLite = output

			continue
		}

		println("unexpected output", output)
	}
}

// Inputs returns list of file names to read.
func (f *Flags) Inputs() []Input {
	inputs := flag.Args()

	if f.Input != "" {
		inputs = append(inputs, strings.Split(f.Input, ",")...)
	}

	res := make([]Input, 0, len(inputs))

	for _, fn := range inputs {
		if strings.HasPrefix(fn, "-") {
			break
		}

		res = append(res, Input{FileName: fn})
	}

	return res
}
