"""Package import sanity checks for the Delta lakehouse package."""

import delta_crops


def test_package_is_importable() -> None:
    assert delta_crops.__version__ == "0.1.0"
