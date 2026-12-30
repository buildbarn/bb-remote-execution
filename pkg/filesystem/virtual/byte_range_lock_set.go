package virtual

// ByteRangeLockType is an enumeration that controls what kind of lock
// needs to be acquired.
type ByteRangeLockType int

const (
	// ByteRangeLockTypeUnlocked indicates that a byte range should
	// be unlocked. This value can only be provided to Set(); not
	// Test(). It is equivalent to POSIX's F_UNLCK.
	ByteRangeLockTypeUnlocked ByteRangeLockType = iota
	// ByteRangeLockTypeLockedExclusive indicates that a byte range
	// should be locked exclusively for writing. It is equivalent to
	// POSIX's F_WRLCK.
	ByteRangeLockTypeLockedExclusive
	// ByteRangeLockTypeLockedShared indicates that a byte range
	// should be locked shared for reading. It is equivalent to
	// F_RDLCK.
	ByteRangeLockTypeLockedShared
)

// ByteRangeLockOwnerFile is the state through which an owner acquired a
// lock. An owner may lock the same file through multiple of these (e.g.,
// by opening the file repeatedly).
type ByteRangeLockOwnerFile interface {
	comparable

	// AdjustLockCount is invoked by ByteRangeLockSet when the
	// number of entries in the set belonging to this owner file
	// increases (positive) or decreases (negative).
	AdjustLockCount(delta int)
}

// ByteRangeLock holds information on a lock held on a non-empty range
// of bytes.
//
// Each lock has an owner associated with it, which is used to determine
// whether locks conflict, and which existing locks need to be replaced.
// It also has an owner file, which is the state through which the lock
// was acquired. Adjacent or overlapping locks are only merged if both
// of these are equal.
type ByteRangeLock[Owner comparable, OwnerFile ByteRangeLockOwnerFile] struct {
	Start uint64
	End   uint64
	Owner Owner
	// OwnerFile is ignored by Test(), and by Set() if Type is
	// ByteRangeLockTypeUnlocked.
	OwnerFile OwnerFile
	Type      ByteRangeLockType
}

// canMerge returns whether two locks held by the same owner can be
// represented by a single entry if they are adjacent or overlap.
func (l *ByteRangeLock[Owner, OwnerFile]) canMerge(other *ByteRangeLock[Owner, OwnerFile]) bool {
	return l.Type == other.Type && l.OwnerFile == other.OwnerFile
}

type byteRangeLockEntry[Owner comparable, OwnerFile ByteRangeLockOwnerFile] struct {
	previous *byteRangeLockEntry[Owner, OwnerFile]
	next     *byteRangeLockEntry[Owner, OwnerFile]
	lock     ByteRangeLock[Owner, OwnerFile]
}

func (le *byteRangeLockEntry[Owner, OwnerFile]) insertBefore(leNew *byteRangeLockEntry[Owner, OwnerFile]) {
	leNew.previous = le.previous
	leNew.next = le
	leNew.previous.next = leNew
	le.previous = leNew
}

func (le *byteRangeLockEntry[Owner, OwnerFile]) remove() {
	le.previous.next = le.next
	le.next.previous = le.previous
	le.previous = nil
	le.next = nil
}

// ByteRangeLockSet is a set for ByteRangeLocks applied against the same
// file. The set is modeled as a linked list, where entries are sorted
// by starting address. All entries describe disjoint non-empty ranges
// of bytes, except for shared locks with distinct owners.
type ByteRangeLockSet[Owner comparable, OwnerFile ByteRangeLockOwnerFile] struct {
	list byteRangeLockEntry[Owner, OwnerFile]
}

// Initialize the ByteRangeLockSet, so that it does not contain any
// locks.
func (ls *ByteRangeLockSet[Owner, OwnerFile]) Initialize() {
	ls.list.previous = &ls.list
	ls.list.next = &ls.list
}

// Set a byte range to a given lock. Calls to this method must generally
// be preceded by calls to Test(), as it is assumed the lock to be
// inserted does not conflict with the locks that are currently held.
//
// Any locks in the range held by the same owner are replaced, regardless
// of the owner file through which they were acquired. The lock counts of
// all owner files whose number of entries in the set changes are
// adjusted. This can be used by the caller to determine when an owner
// file can be released.
func (ls *ByteRangeLockSet[Owner, OwnerFile]) Set(lProvided *ByteRangeLock[Owner, OwnerFile]) {
	leNew := &byteRangeLockEntry[Owner, OwnerFile]{
		lock: *lProvided,
	}
	lNew := &leNew.lock

	// Find the spot where to insert the new entry.
	var leTrailing *byteRangeLockEntry[Owner, OwnerFile]
	leSearch := ls.list.next
	for {
		lSearch := &leSearch.lock
		if leSearch == &ls.list || lNew.Start <= lSearch.Start {
			// Found the spot where the new entry should be
			// inserted.
			break
		}

		// The new entry starts after the existing entry.
		if lSearch.Owner == lNew.Owner {
			if lNew.canMerge(lSearch) {
				if lNew.Start <= lSearch.End {
					// Beginning of the new entry touches
					// or overlaps with an entry of the
					// same type and owner file. Grow the
					// entry and insert it, so it gets
					// combined.
					lNew.Start = lSearch.Start
					break
				}
			} else {
				if lNew.Start < lSearch.End {
					// Beginning of the new entry overlaps
					// with an entry of a different type
					// or owner file. Truncate the
					// existing entry.
					if lNew.End < lSearch.End {
						// New entry punches a hole in
						// the existing entry. Split it.
						if leTrailing != nil {
							panic("New entry has multiple trailing overlapping entries, which is impossible")
						}
						leTrailing = &byteRangeLockEntry[Owner, OwnerFile]{
							lock: ByteRangeLock[Owner, OwnerFile]{
								Start:     lNew.End,
								End:       lSearch.End,
								Owner:     lSearch.Owner,
								OwnerFile: lSearch.OwnerFile,
								Type:      lSearch.Type,
							},
						}
						lSearch.End = lNew.Start
					}
					lSearch.End = lNew.Start
				}
			}
		}
		leSearch = leSearch.next
	}

	// Insert the new entry, except if we're unlocking.
	if lNew.Type != ByteRangeLockTypeUnlocked {
		leSearch.insertBefore(leNew)
		lNew.OwnerFile.AdjustLockCount(1)
	}

	// Merge successive entries into the new entry.
	for {
		lSearch := &leSearch.lock
		if leSearch == &ls.list || lNew.End < lSearch.Start {
			// New entry does not affect any entries beyond
			// this point.
			break
		}

		leSearchNext := leSearch.next
		if lSearch.Owner == lNew.Owner {
			if lNew.End >= lSearch.End {
				// New entry completely overlaps with an
				// existing entry. Remove the existing
				// entry.
				leSearch.remove()
				lSearch.OwnerFile.AdjustLockCount(-1)
			} else {
				if lNew.canMerge(lSearch) {
					// End of new entry touches or
					// overlaps with an entry of the
					// same type and owner file.
					// Combine them.
					lNew.End = lSearch.End
					leSearch.remove()
					lSearch.OwnerFile.AdjustLockCount(-1)
				} else {
					// End of new entry touches or
					// overlaps with an entry of a
					// different type or owner file.
					// Remove the leading part of
					// the entry and move it to a
					// location further down the
					// list.
					if leTrailing != nil {
						panic("New entry has multiple trailing overlapping entries, which is impossible")
					}
					leTrailing = leSearch
					lSearch.Start = lNew.End
					leSearch.remove()
					lSearch.OwnerFile.AdjustLockCount(-1)
				}
			}
		}
		leSearch = leSearchNext
	}

	// Insert the trailing part of the entry whose leading part got
	// overwritten, or in which a hole got punched.
	if leTrailing != nil {
		leSearch.insertBefore(leTrailing)
		leTrailing.lock.OwnerFile.AdjustLockCount(1)
	}
}

// RemoveOwnerFile removes all locks that were acquired through a given
// owner file. Locks that the same owner acquired through other owner
// files are left in place.
func (ls *ByteRangeLockSet[Owner, OwnerFile]) RemoveOwnerFile(ownerFile OwnerFile) {
	delta := 0
	for le := ls.list.next; le != &ls.list; {
		leNext := le.next
		if le.lock.OwnerFile == ownerFile {
			le.remove()
			delta++
		}
		le = leNext
	}
	ownerFile.AdjustLockCount(-delta)
}

// Test whether a new lock to be inserted does not conflict with any of
// the other locks registered in the set.
func (ls *ByteRangeLockSet[Owner, OwnerFile]) Test(lTest *ByteRangeLock[Owner, OwnerFile]) *ByteRangeLock[Owner, OwnerFile] {
	leSearch := ls.list.next
	for {
		lSearch := &leSearch.lock
		if leSearch == &ls.list || lSearch.Start >= lTest.End {
			// At the end of the list, or there are no
			// longer any entries that follow that have any
			// overlap.
			return nil
		}
		if lSearch.Owner != lTest.Owner && lSearch.End > lTest.Start && (lSearch.Type == ByteRangeLockTypeLockedExclusive || lTest.Type == ByteRangeLockTypeLockedExclusive) {
			// Found a conflicting entry.
			return lSearch
		}
		leSearch = leSearch.next
	}
}
