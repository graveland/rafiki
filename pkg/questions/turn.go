// SPDX-License-Identifier: Apache-2.0

package questions

// DeriveTurn reports whose move it is.
//
// It reads the thread by seq, never by timestamp: for an open question it is
// TurnAsker when the highest-seq reply or edit event is the operator's, and
// TurnOperator otherwise (including when the thread has neither). An operator's
// answer or withdrawal, and any reply on a final question, do not enter the
// derivation; a final question has no turn, and TurnOperator is what an unused
// turn reads as. That is why a waiting check must ask
// [Question.AwaitingOperator] and never the turn alone.
//
// Seq is unique within a question (it is the event table's primary key), so no
// tie is possible.
func DeriveTurn(state State, events []Event) Turn {
	if state != StateOpen {
		return TurnOperator
	}
	var latest *Event
	for i := range events {
		e := events[i]
		if e.Kind != EventReply && e.Kind != EventEdit {
			continue
		}
		if latest == nil || e.Seq > latest.Seq {
			latest = &events[i]
		}
	}
	if latest != nil && latest.AuthorKind == AuthorOperator {
		return TurnAsker
	}
	return TurnOperator
}

// LatestOperatorSeq returns the highest seq among the operator's events, or 0
// when the operator has not acted yet. It is the delivery cursor's target: an
// asker given everything up to this seq has the whole operator side of the
// record.
func LatestOperatorSeq(events []Event) int64 {
	var latest int64
	for _, e := range events {
		if e.AuthorKind != AuthorOperator {
			continue
		}
		if e.Seq > latest {
			latest = e.Seq
		}
	}
	return latest
}
