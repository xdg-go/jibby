// Copyright 2020 by David A. Golden. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package jibby

import "bufio"

// The decoder reads input through a window: a slice of the bytes buffered in
// d.json, starting at d.json's read position.  The first d.consumed bytes of
// the window have been read by the decoder but not yet discarded from d.json.
// Reading from the window avoids a bufio call per byte.  The methods below
// mirror the bufio.Reader methods of the same names, including when
// unreadByte may succeed, with one exception: after readByte fails, bufio can
// unread the byte before the failure, but unreadByte fails.  The decoder never
// unreads after a failed read.
//
// Any call on d.json must be preceded by syncWindow and followed by
// refreshWindow, because bufio may move or overwrite its buffer.

// refreshWindow points the window at everything d.json has buffered.  It does
// no I/O.
func (d *Decoder) refreshWindow() {
	d.window, _ = d.json.Peek(d.json.Buffered())
	d.consumed = 0
}

// syncWindow discards consumed bytes from d.json, so its read position
// matches the decoder's.
func (d *Decoder) syncWindow() {
	if d.consumed > 0 {
		_, _ = d.json.Discard(d.consumed)
		d.window = d.window[d.consumed:]
		d.consumed = 0
	}
}

// unconsumed returns the buffered bytes not yet consumed, without I/O.  Like
// peek, it prevents a following unreadByte.
func (d *Decoder) unconsumed() []byte {
	d.canUnread = false
	return d.window[d.consumed:]
}

// fillWindow blocks until at least one unconsumed byte is buffered, or
// returns the read error.
func (d *Decoder) fillWindow() error {
	d.syncWindow()
	_, err := d.json.Peek(1)
	d.refreshWindow()
	return err
}

func (d *Decoder) readByte() (byte, error) {
	if d.consumed < len(d.window) {
		ch := d.window[d.consumed]
		d.consumed++
		d.canUnread = true
		return ch, nil
	}
	return d.readByteSlow()
}

func (d *Decoder) readByteSlow() (byte, error) {
	if err := d.fillWindow(); err != nil {
		d.canUnread = false
		return 0, err
	}
	d.consumed = 1
	d.canUnread = true
	return d.window[0], nil
}

func (d *Decoder) unreadByte() error {
	if !d.canUnread {
		return bufio.ErrInvalidUnreadByte
	}
	d.consumed--
	d.canUnread = false
	return nil
}

func (d *Decoder) peek(n int) ([]byte, error) {
	d.canUnread = false
	if n <= len(d.window)-d.consumed {
		return d.window[d.consumed : d.consumed+n], nil
	}
	return d.peekSlow(n)
}

func (d *Decoder) peekSlow(n int) ([]byte, error) {
	d.syncWindow()
	buf, err := d.json.Peek(n)
	d.refreshWindow()
	return buf, err
}

func (d *Decoder) discard(n int) (int, error) {
	d.canUnread = false
	if n <= len(d.window)-d.consumed {
		d.consumed += n
		return n, nil
	}
	return d.discardSlow(n)
}

func (d *Decoder) discardSlow(n int) (int, error) {
	d.syncWindow()
	discarded, err := d.json.Discard(n)
	d.refreshWindow()
	return discarded, err
}
