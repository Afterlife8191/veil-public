// Package model defines the Veil v2 coordinator's identifiers, enumerations,
// immutable record types, and lifecycle transition rules.
//
// It is the base of the coordinator dependency graph: model
// imports no higher coordinator package, and no provider-specific type is
// allowed to reach it. Everything here is pure data plus the rules that decide
// which values and which state changes are legal; persistence, policy,
// scheduling, and transport live above it.
//
// Two properties are load-bearing for the layers above:
//
// - Every lifecycle transition is explicit and validated here, so no caller
// can invent one with ad hoc SQL.
// - Every identifier that can reach a filesystem path, a provider argument
// array, or an SQL identifier is validated here before use.
package model
