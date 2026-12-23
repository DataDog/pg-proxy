// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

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
