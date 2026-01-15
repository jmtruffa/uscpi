// downloadUSCPI.go
package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	srcURL          = "https://download.bls.gov/pub/time.series/cu/cu.data.1.AllItems"
	targetSeriesID  = "CUUR0000SA0" // CPI-U, All items, seasonally adjusted
	tableName       = "public.USCPI"
	httpTimeout     = 60 * time.Second
	maxLineSizeByte = 1024 * 1024 // 1MB por línea, por seguridad
)

type Row struct {
	SeriesID      string
	Year          int
	Period        string
	Value         float64
	FootnoteCodes string // puede venir vacío
}

func main() {
	ctx := context.Background()

	body, err := fetchFile(ctx, srcURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error descargando archivo: %v\n", err)
		os.Exit(1)
	}
	defer body.Close()

	rows, err := parseAndFilter(body, targetSeriesID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error parseando archivo: %v\n", err)
		os.Exit(1)
	}
	if len(rows) == 0 {
		fmt.Fprintln(os.Stderr, "no se encontraron filas para la serie solicitada")
		os.Exit(1)
	}
	fmt.Printf("Filas leídas para %s: %d\n", targetSeriesID, len(rows))

	connStr, err := buildConnStringFromEnv()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error con variables de entorno: %v\n", err)
		os.Exit(1)
	}

	if err := saveToPostgres(ctx, connStr, rows); err != nil {
		fmt.Fprintf(os.Stderr, "error guardando en Postgres: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("OK: datos guardados en", tableName)
}

func fetchFile(ctx context.Context, url string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	// User-Agent “de navegador” por si hubiera filtros básicos
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; USCPI-Downloader/1.0; +https://example.com)")
	req.Header.Set("Accept", "text/plain,*/*;q=0.8")

	client := &http.Client{Timeout: httpTimeout}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET %s: %w", url, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		defer resp.Body.Close()
		return nil, fmt.Errorf("status HTTP no exitoso: %s", resp.Status)
	}
	return resp.Body, nil
}

// El archivo viene con columnas: series_id, year, period, value, footnote_codes
// separadas por tabs o espacios. También puede traer encabezado.
// Parseamos flexible: split por whitespace y validamos número de campos.
func parseAndFilter(r io.Reader, keepSeries string) ([]Row, error) {
	sc := bufio.NewScanner(r)
	buf := make([]byte, 0, 64*1024)
	sc.Buffer(buf, maxLineSizeByte)

	var out []Row
	lineNum := 0

	for sc.Scan() {
		lineNum++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		// Ignorar encabezado si aparece
		if strings.HasPrefix(line, "series_id") {
			continue
		}

		// Split por cualquier whitespace (tabs/espacios)
		fields := strings.Fields(line)
		// BLS a veces incluye footnote_codes vacío -> 4 o 5 campos
		// Esperamos al menos 4: series_id, year, period, value [, footnote_codes]
		if len(fields) < 4 {
			// línea rara: intentar con split por tab como fallback
			fields = strings.Split(line, "\t")
			if len(fields) < 4 {
				return nil, fmt.Errorf("línea %d con columnas insuficientes: %q", lineNum, line)
			}
			for i := range fields {
				fields[i] = strings.TrimSpace(fields[i])
			}
		}

		seriesID := fields[0]
		yearStr := fields[1]
		period := fields[2]
		valueStr := fields[3]
		footnote := ""
		if len(fields) >= 5 {
			footnote = fields[4]
		}

		if seriesID != keepSeries {
			continue
		}

		year, err := strconv.Atoi(yearStr)
		if err != nil {
			return nil, fmt.Errorf("línea %d: year inválido %q: %w", lineNum, yearStr, err)
		}

		// Saltar filas con valores faltantes (representados como "-")
		if valueStr == "-" {
			continue
		}

		val, err := strconv.ParseFloat(valueStr, 64)
		if err != nil {
			return nil, fmt.Errorf("línea %d: value inválido %q: %w", lineNum, valueStr, err)
		}

		out = append(out, Row{
			SeriesID:      seriesID,
			Year:          year,
			Period:        period,
			Value:         val,
			FootnoteCodes: footnote,
		})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func buildConnStringFromEnv() (string, error) {
	user := os.Getenv("POSTGRES_USER")
	pass := os.Getenv("POSTGRES_PASSWORD")
	host := os.Getenv("POSTGRES_HOST")
	port := os.Getenv("POSTGRES_PORT")
	db := os.Getenv("POSTGRES_DB")

	if user == "" || pass == "" || host == "" || db == "" {
		return "", errors.New("faltan variables: POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_HOST, POSTGRES_DB")
	}
	if port == "" {
		port = "5432"
	}
	// pgx acepta esta URL
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s", urlEscape(user), urlEscape(pass), host, port, db), nil
}

// escapado mínimo para user/pass
func urlEscape(s string) string {
	r := strings.NewReplacer("@", "%40", ":", "%3A", "/", "%2F", "?", "%3F", "#", "%23")
	return r.Replace(s)
}

func saveToPostgres(ctx context.Context, connStr string, rows []Row) error {
	conn, err := pgx.Connect(ctx, connStr)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	ddl := `
    DROP TABLE IF EXISTS "USCPI";
    CREATE TABLE "USCPI" (
        series_id       TEXT NOT NULL,
        year            INTEGER NOT NULL,
        period          TEXT NOT NULL,
        value           DOUBLE PRECISION NOT NULL,
        footnote_codes  TEXT,
        CONSTRAINT uscpi_unique UNIQUE (series_id, year, period)
    );`
	if _, err := conn.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("creando tabla: %w", err)
	}

	// COPY hacia la tabla en mayúsculas
	copySrc := pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
		r := rows[i]
		return []any{r.SeriesID, r.Year, r.Period, r.Value, nullIfEmpty(r.FootnoteCodes)}, nil
	})
	if _, err := conn.CopyFrom(
		ctx,
		pgx.Identifier{"USCPI"}, // importante: acá también en mayúsculas
		[]string{"series_id", "year", "period", "value", "footnote_codes"},
		copySrc,
	); err != nil {
		return fmt.Errorf("COPY a \"USCPI\": %w", err)
	}

	// Índice opcional
	_, _ = conn.Exec(ctx, `CREATE INDEX IF NOT EXISTS uscpi_idx ON "USCPI" (series_id, year, period);`)

	// Chequeo de duplicados
	var total, distintos int64
	_ = conn.QueryRow(ctx, `SELECT COUNT(*) FROM "USCPI"`).Scan(&total)
	_ = conn.QueryRow(ctx, `SELECT COUNT(*) FROM (SELECT DISTINCT series_id, year, period FROM "USCPI") t`).Scan(&distintos)
	fmt.Printf("Filas cargadas: %d | combos únicos: %d\n", total, distintos)

	return nil
}

func nullIfEmpty(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return s
}

// 1) De-dupe en memoria
func dedupe(rows []Row) []Row {
	type key struct {
		s string
		y int
		p string
	}
	m := make(map[key]Row, len(rows))
	for _, r := range rows {
		k := key{strings.ToUpper(strings.TrimSpace(r.SeriesID)), r.Year, strings.ToUpper(strings.TrimSpace(r.Period))}
		m[k] = r // último gana
	}
	out := make([]Row, 0, len(m))
	for _, r := range m {
		out = append(out, r)
	}
	return out
}
