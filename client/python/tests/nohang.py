# SPDX-License-Identifier: Apache-2.0
"""An end for a test that may deadlock on the GIL: such a deadlock stops every thread of the process, pytest's too."""

import contextlib
import faulthandler
import os

import pytest


@pytest.fixture(autouse=True)
def no_hang(request):
    """After five minutes a thread that needs no GIL writes every thread's stack and ends the process."""
    # to the real stderr: what pytest captured is lost with the process
    capture = request.config.pluginmanager.getplugin("capturemanager")
    with capture.global_and_fixture_disabled() if capture else contextlib.nullcontext():
        err = os.dup(2)
    faulthandler.dump_traceback_later(300, exit=True, file=err)
    yield
    faulthandler.cancel_dump_traceback_later()
    os.close(err)
