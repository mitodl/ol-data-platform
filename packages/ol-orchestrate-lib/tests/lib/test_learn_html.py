import pytest
from ol_orchestrate.lib.learn_html import learn_clean_data


@pytest.mark.parametrize("value", [None, ""])
def test_no_value_is_an_empty_string_as_in_learn(value):
    assert learn_clean_data(value) == ""


def test_references_are_decoded_and_tags_off_the_allowlist_dropped():
    cleaned = learn_clean_data(
        '<p class="x">A&nbsp;student&rsquo;s <a href="/t">talk</a></p>'
        "<script>x</script>"
    )

    assert cleaned == "<p>A&nbsp;student\N{RIGHT SINGLE QUOTATION MARK}s talk</p>"
