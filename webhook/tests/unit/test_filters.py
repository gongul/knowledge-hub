class TestNotionFilter:
    def test_page_created_enqueued(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.created", "data": {}}) is True

    def test_page_deleted_enqueued(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.deleted", "data": {}}) is True

    def test_unknown_event_ignored(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "database.updated", "data": {}}) is False

    def test_page_updated_with_has_content_changes(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated", "data": {"has_content_changes": True}}) is True

    def test_page_updated_with_updated_blocks(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated", "data": {"updated_blocks": ["block-id"]}}) is True

    def test_page_updated_property_only_ignored(self):
        from filters import should_enqueue_notion
        payload = {"type": "page.updated", "data": {"updated_properties": ["status", "priority"]}}
        assert should_enqueue_notion(payload) is False

    def test_page_updated_title_change_enqueued(self):
        from filters import should_enqueue_notion
        payload = {"type": "page.updated", "data": {"updated_properties": ["title", "status"]}}
        assert should_enqueue_notion(payload) is True

    def test_page_updated_fallback_no_info_enqueued(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated", "data": {}}) is True

    def test_page_updated_no_data_key_fallback(self):
        from filters import should_enqueue_notion
        assert should_enqueue_notion({"type": "page.updated"}) is True


class TestGitHubFilter:
    def test_issues_opened_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "opened"}) is True

    def test_issues_edited_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "edited"}) is True

    def test_issues_closed_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "closed"}) is True

    def test_issues_reopened_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "reopened"}) is True

    def test_issues_labeled_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issues", {"action": "labeled"}) is False

    def test_issue_comment_created_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issue_comment", {"action": "created"}) is True

    def test_issue_comment_edited_enqueued(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issue_comment", {"action": "edited"}) is True

    def test_issue_comment_deleted_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("issue_comment", {"action": "deleted"}) is False

    def test_pull_request_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("pull_request", {"action": "opened"}) is False

    def test_push_event_ignored(self):
        from filters import should_enqueue_github
        assert should_enqueue_github("push", {}) is False
