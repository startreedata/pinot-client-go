package pinot

import (
	"fmt"
	"io"
	"math"
	"math/big"
	"strings"
	"time"
)

// Connection to Pinot, normally created through calls to the {@link ConnectionFactory}.
type Connection struct {
	transport           clientTransport
	brokerSelector      brokerSelector
	trace               bool
	useMultistageEngine bool
}

// UseMultistageEngine for the connection
func (c *Connection) UseMultistageEngine(useMultistageEngine bool) {
	c.useMultistageEngine = useMultistageEngine
}

// ExecuteSQL for a given table
func (c *Connection) ExecuteSQL(table string, query string) (*BrokerResponse, error) {
	brokerAddress, err := c.brokerSelector.selectBroker(table)
	if err != nil {
		return nil, fmt.Errorf("unable to find an available broker for table %s, Error: %v", table, err)
	}
	brokerResp, err := c.transport.execute(brokerAddress, &Request{
		queryFormat:         "sql",
		query:               query,
		trace:               c.trace,
		useMultistageEngine: c.useMultistageEngine,
	})
	if err != nil {
		return nil, fmt.Errorf("caught exception to execute SQL query %s, Error: %w", query, err)
	}
	return brokerResp, err
}

// ExecuteSQLWithParams executes an SQL query with parameters for a given table
func (c *Connection) ExecuteSQLWithParams(table string, queryPattern string, params []interface{}) (*BrokerResponse, error) {
	query, err := formatQuery(queryPattern, params)
	if err != nil {
		return nil, fmt.Errorf("failed to format query: %v", err)
	}
	return c.ExecuteSQL(table, query)
}

// splitQuery splits only at bind markers outside SQL literals, identifiers and comments.
func splitQuery(query string) []string {
	var parts []string
	start := 0
	for i := 0; i < len(query); i++ {
		switch {
		case query[i] == '?':
			parts = append(parts, query[start:i])
			start = i + 1
		case query[i] == '\'' || query[i] == '"':
			// Doubled quotes are equivalent to adjacent quoted spans.
			quote := query[i]
			i++
			for i < len(query) && query[i] != quote {
				i++
			}
		case strings.HasPrefix(query[i:], "--"), strings.HasPrefix(query[i:], "//"):
			for i < len(query) && query[i] != '\n' && query[i] != '\r' {
				i++
			}
		case strings.HasPrefix(query[i:], "/*"):
			end := strings.Index(query[i+2:], "*/")
			if end < 0 {
				return append(parts, query[start:])
			}
			i += end + 3
		}
	}
	return append(parts, query[start:])
}

func formatQuery(queryPattern string, params []interface{}) (string, error) {
	parts := splitQuery(queryPattern)
	numPlaceholders := len(parts) - 1
	if numPlaceholders != len(params) {
		return "", fmt.Errorf("number of placeholders in queryPattern (%d) does not match number of params (%d)", numPlaceholders, len(params))
	}

	var newQuery strings.Builder
	for i, param := range params {
		newQuery.WriteString(parts[i])
		formattedParam, err := formatArg(param)
		if err != nil {
			return "", fmt.Errorf("failed to format parameter: %v", err)
		}
		newQuery.WriteString(formattedParam)
	}
	// Add the last part of the query, which does not follow a '?'
	newQuery.WriteString(parts[len(parts)-1])
	return newQuery.String(), nil
}

func formatArg(value interface{}) (string, error) {
	switch v := value.(type) {
	case string:
		// For pinot type - STRING - enclose in single quotes
		return escapeStringValue(v), nil
	case *big.Int:
		if v == nil {
			return "", fmt.Errorf("nil *big.Int parameter")
		}
		return fmt.Sprintf("'%v'", v), nil
	case *big.Float:
		if v == nil || v.IsInf() {
			return "", fmt.Errorf("invalid *big.Float parameter")
		}
		return fmt.Sprintf("'%v'", v), nil
	case []byte:
		// For pinot type - BYTES - convert to Hex string and enclose in single quotes
		hexString := fmt.Sprintf("%x", v)
		return fmt.Sprintf("'%s'", hexString), nil
	case time.Time:
		// For pinot type - TIMESTAMP - convert to ISO8601 format and enclose in single quotes
		return fmt.Sprintf("'%s'", v.Format("2006-01-02 15:04:05.000")), nil
	case float32:
		return formatFloat(v)
	case float64:
		return formatFloat(v)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, bool:
		return fmt.Sprintf("%v", v), nil
	default:
		// Throw error for unsupported types
		return "", fmt.Errorf("unsupported type: %T", v)
	}
}

func formatFloat[T float32 | float64](v T) (string, error) {
	if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
		return "", fmt.Errorf("non-finite float parameter")
	}
	return fmt.Sprintf("%v", v), nil
}

func escapeStringValue(s string) string {
	return fmt.Sprintf("'%s'", strings.ReplaceAll(s, "'", "''"))
}

// OpenTrace for the connection
func (c *Connection) OpenTrace() {
	c.trace = true
}

// Close releases resources held by the connection's transport, such as the
// pooled gRPC broker connections. The HTTP transport does not own the
// http.Client it was given, so Close is a no-op for it. The connection must
// not be used after Close.
func (c *Connection) Close() error {
	if closer, ok := c.transport.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

// CloseTrace for the connection
func (c *Connection) CloseTrace() {
	c.trace = false
}
