package mcp

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Agentic Standard v2 (AS-1, ADR 0038): every tool this server registers
// declares exactly one authority level in its Meta under authorityMetaKey; the
// fleet rule is .claude/rules/fleet/agent-authority.md. L1 reads facts, L2 is a
// pure recommendation, L3 changes state, L4 is an autonomous write. This
// server is read-only (ADR 0002) and recommends nothing, so only L1 is
// declared; a new level constant arrives with the first tool that needs it
// (the unused and unparam linters refuse dead ones).
const (
	// authorityMetaKey is the tools/list _meta key carrying a tool's level.
	authorityMetaKey = "com.warehouse/authority"
	// authorityL1 reads facts and changes nothing.
	authorityL1 = "L1"
)

// authorityL1Meta is the Meta a read tool registers to declare level L1. The
// level is a declaration for callers and reviewers, not access control: the
// surface stays unauthenticated like REST.
func authorityL1Meta() mcp.Meta { return mcp.Meta{authorityMetaKey: authorityL1} }
