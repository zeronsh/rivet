package rivet

import "core:testing"

@(test)
private_errors_with_a_client_remedy_keep_fixed_text :: proc(t: ^testing.T) {
	overloaded := masked(Remote_Error{group = "actor", code = "overloaded", message = "queue full: 512 pending for actor abc"})
	testing.expect(t, overloaded.message != INTERNAL_MESSAGE)
	testing.expect(t, overloaded.message != "queue full: 512 pending for actor abc")

	sqlite := masked(Remote_Error{group = "sqlite", code = "remote_indeterminate_result", message = "commit lost: secret path"})
	testing.expect_value(t, sqlite.message, private_error_message("sqlite", "remote_indeterminate_result"))

	other := masked(Remote_Error{group = "core", code = "internal_error", message = "secret detail"})
	testing.expect_value(t, other.message, INTERNAL_MESSAGE)
}
