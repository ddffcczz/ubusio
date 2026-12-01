// Package ubusio is a pure-Go client and server library for ubus, the
// OpenWrt micro bus.
//
// It talks the ubus wire protocol directly over the unix socket of ubusd
// and has no cgo or external process dependencies. The blobmsg
// subpackage implements the blob/blobmsg message encoding used on the
// wire.
//
// The package is under active development; the API is not yet stable.
package ubusio
