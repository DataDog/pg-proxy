// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/DataDog/pg-proxy/pkg/classifier"
)

// ReadFallbackBackend optionally offers read checkouts while the leader is unhealthy.
// Implementations must recheck availability when handling LinkRequest.ForReadFallback.
type ReadFallbackBackend interface {
	ReadFallbackRequired() bool
}

func readFallbackRequired(backend Backend) bool {
	for range maxBackendUnwrapDepth {
		if fallback, ok := backend.(ReadFallbackBackend); ok {
			return fallback.ReadFallbackRequired()
		}
		wrapper, ok := backend.(interface{ Unwrap() Backend })
		if !ok {
			return false
		}
		backend = wrapper.Unwrap()
	}
	return false
}

func (s *Session) readFallbackEligible(action ClientMessageAction) bool {
	if !readFallbackRequired(s.backend) {
		return false
	}
	sql, protocol, ok := s.readFallbackSQL(action)
	if !ok {
		return false
	}
	start := time.Now()
	classification, err := classifier.Classify(sql)
	s.recordQueryParseFinished(time.Since(start))
	if err != nil {
		recordQueryClassificationFailed(sql, err)
		return false
	}
	s.recordQueryClassified(sql, protocol, classification)
	return classification.ReadOnly
}

func (s *Session) readFallbackSQL(action ClientMessageAction) (string, PGQueryProtocolType, bool) {
	switch msg := action.ProxyMsgToPg.(type) {
	case *pgproto3.Query:
		return msg.String, SimpleQueryProtocol, true
	case *pgproto3.Parse:
		return msg.Query, ExtendedQueryProtocol, true
	case *pgproto3.Bind, *pgproto3.Describe:
		stmt := action.CheckExistingPreparedStmt
		if action.EnsureUnnamedPreparedStmt {
			stmt = s.unnamedStmt
		}
		if stmt != nil {
			return stmt.GetSQLQuery(), ExtendedQueryProtocol, true
		}
	}
	return "", "", false
}
