package a2a

// authorityL1Tag is the AS-1 authority declaration (Agentic Standard v2,
// ADR 0038) every skill on the Agent Card carries as a tag. L1 inform reads
// facts and changes nothing; L2 recommend returns a proposal and changes
// nothing; L3 is a state change behind a caller-side human confirmation. This
// agent is read-only (ADR 0030) and computes no recommendation, so both of its
// skills are L1. A new level constant arrives with the first skill that needs
// it.
const authorityL1Tag = "authority:L1"
