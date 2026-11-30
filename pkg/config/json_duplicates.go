// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// rejectDuplicateJSONFields checks a document after the normal decoder has
// validated its syntax and schema. Tokenizing preserves repeated object keys,
// including names that differ only in JSON escaping, which Decode would merge.
func rejectDuplicateJSONFields(data []byte) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber() // Inspect keys without converting otherwise valid numbers to float64.
	return checkJSONValue(d, data)
}

func checkJSONValue(d *json.Decoder, data []byte) error {
	token, err := d.Token()
	if err != nil {
		// Never expose decoder errors: they can contain credential values.
		return errors.New("invalid configuration JSON: check syntax")
	}
	switch token {
	case json.Delim('{'):
		seen := make(map[string]bool)
		for d.More() {
			offset := int(d.InputOffset())
			key, err := d.Token()
			if err != nil {
				return errors.New("invalid configuration JSON: check syntax")
			}
			name, ok := key.(string)
			if !ok {
				return errors.New("invalid configuration JSON: expected an object key")
			}
			if seen[name] {
				// InputOffset precedes the comma and whitespace before this key.
				for offset < len(data) && data[offset] != '"' {
					offset++
				}
				line := bytes.Count(data[:offset], []byte{'\n'}) + 1
				column := offset - bytes.LastIndexByte(data[:offset], '\n')
				return fmt.Errorf("configuration JSON at line %d, column %d: duplicate field", line, column)
			}
			seen[name] = true
			if err := checkJSONValue(d, data); err != nil {
				return err
			}
		}
	case json.Delim('['):
		for d.More() {
			if err := checkJSONValue(d, data); err != nil {
				return err
			}
		}
	default:
		return nil
	}
	if _, err := d.Token(); err != nil { // Consume the closing delimiter.
		return errors.New("invalid configuration JSON: check syntax")
	}
	return nil
}
