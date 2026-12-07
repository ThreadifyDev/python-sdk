from threadify.thread import ThreadInstance


def test_only_can_and_wait_for_remain():
    assert callable(ThreadInstance.can)
    assert callable(ThreadInstance.wait_for)
    for removed in ("should", "next", "wait_for_validation"):
        assert not hasattr(ThreadInstance, removed)
