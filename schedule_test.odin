package rivet

import "core:testing"

@(test)
scheduled_action_limit_stays_below_the_alarm_ack_deadline :: proc(t: ^testing.T) {
	// The engine's default deadline: the margin is a tenth of it.
	testing.expect_value(t, scheduled_action_limit(300_000, 600_000), 270_000)
	// The action timeout wins when it is shorter.
	testing.expect_value(t, scheduled_action_limit(300_000, 60_000), 60_000)
	// No deadline advertised yet: assume the engine's default.
	testing.expect_value(t, scheduled_action_limit(0, 600_000), 270_000)
	// The margin is at least 5 s.
	testing.expect_value(t, scheduled_action_limit(20_000, 600_000), 15_000)
	// A deadline too short for the margin still leaves the action half of it.
	testing.expect_value(t, scheduled_action_limit(6_000, 600_000), 3_000)
}
