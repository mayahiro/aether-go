package chunk

import "iter"

const (
	RawRole byte = iota + 1
	TableRole
	SchemaRole
	ParentRole
	ChildRole
	BlobRole
)

type Edge struct {
	Owner Hash32
	Role  byte
	Slot  uint16
}

func (v View) Edges(owner Hash32) iter.Seq2[Edge, Hash32] {
	return func(yield func(Edge, Hash32) bool) {
		send := func(role byte, slot int, h Hash32) bool {
			return h == (Hash32{}) || yield(Edge{owner, role, uint16(slot)}, h)
		}
		switch v.Kind() {
		case Commit:
			if !send(RawRole, 0, v.Root()) || !send(TableRole, 0, v.TableRoot()) || !send(SchemaRole, 0, v.SchemaHash()) {
				return
			}
			for i := range v.Len() {
				if !send(ParentRole, i, v.Parent(i)) {
					return
				}
			}
		case Internal, Leaf:
			role := ChildRole
			if v.Kind() == Leaf {
				role = BlobRole
			}
			for i := range v.Len() {
				if !send(role, i, v.Item(i).Hash) {
					return
				}
			}
		}
	}
}
