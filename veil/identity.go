package veil

import (
	"os"
	"strings"
)

// Roles are the default roles `veil init` scaffolds inboxes for. They are a
// convenience, not a constraint: Send creates a recipient's box on first use,
// so any name passing ValidateName is addressable without registration.
var Roles = []string{
	"owner", "planner", "builder", "reviewer",
	"releaser", "analyst", "reporter", "archivist",
}

// Identity is the resolved "who am I" for a Veil invocation.
type Identity struct {
	Role  string // the agent's role; its shared inbox
	Agent string // the specific instance; defaults to Role
}

// ResolveIdentity applies flag → env → default precedence. Empty flag values
// fall back to VEIL_ROLE / VEIL_AGENT; an empty agent defaults to the role.
func ResolveIdentity(roleFlag, agentFlag string) Identity {
	role := roleFlag
	if role == "" {
		role = os.Getenv("VEIL_ROLE")
	}
	agent := agentFlag
	if agent == "" {
		agent = os.Getenv("VEIL_AGENT")
	}
	role = strings.ToLower(strings.TrimSpace(role))
	agent = strings.ToLower(strings.TrimSpace(agent))
	if agent == "" {
		agent = role
	}
	return Identity{Role: role, Agent: agent}
}

// Boxes are the inboxes this identity listens on: its role box, plus its own
// instance box when that differs from the role.
func (id Identity) Boxes() []string {
	var boxes []string
	if id.Role != "" {
		boxes = append(boxes, id.Role)
	}
	if id.Agent != "" && id.Agent != id.Role {
		boxes = append(boxes, id.Agent)
	}
	return boxes
}

// Sender is the name a message from this identity is attributed to.
func (id Identity) Sender() string {
	if id.Agent != "" {
		return id.Agent
	}
	return id.Role
}
