package common

import "strings"

// PyStrList renders strings like Python's repr of a list of str, e.g. ['a', 'b'].
func PyStrList(items []string) string {
	parts := make([]string, len(items))
	for i, s := range items {
		parts[i] = "'" + strings.ReplaceAll(s, "'", "\\'") + "'"
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// PyBool renders True/False like Python.
func PyBool(b bool) string {
	if b {
		return "True"
	}
	return "False"
}
