"""Tests for the CLI's URL resolution, no network.

``import-qc`` takes one or more pre-signed URLs, and where they come from is a **safety** question as
much as an ergonomic one: the signed URL is the only credential in the flow, a stray extra one is a
stray extra import of controlled-access data, and a missed one is an import the operator asked for
and did not get. So the rules are tested rather than left to the option parser's defaults:

- ``--url-files`` names **files**, never URLs -- that is the whole point of the flag, keeping the
  secret out of shell history and the process list.
- ``--url`` and ``--url-files`` add up; ``TERRA_IMPORT_QC_URL`` is a fallback that only applies when
  neither flag was passed.
"""

from __future__ import annotations

import pytest
import typer

from terra_import_prototype.cli import URL_ENV_VAR, _resolve_urls

URL_A = "https://gen3-export.s3.amazonaws.com/a.avro?X-Amz-Signature=aaa"
URL_B = "https://gen3-export.s3.amazonaws.com/b.avro?X-Amz-Signature=bbb"
URL_ENV = "https://gen3-export.s3.amazonaws.com/env.avro?X-Amz-Signature=eee"


@pytest.fixture(autouse=True)
def _no_env_url(monkeypatch):
    """The environment fallback is opt-in per test; a developer's own export must not leak in."""
    monkeypatch.delenv(URL_ENV_VAR, raising=False)


def url_file(tmp_path, name: str, url: str):
    path = tmp_path / name
    path.write_text(f"{url}\n")  # trailing newline: what `cmd > file` actually writes
    return path


def test_a_json_list_of_paths_is_expanded_into_one_url_per_file(tmp_path):
    """--url-files='["./a.txt","./b.txt"]' -- one flag, N files, N URLs, in the order given."""
    a = url_file(tmp_path, "a.txt", URL_A)
    b = url_file(tmp_path, "b.txt", URL_B)

    assert _resolve_urls(None, [f'["{a}","{b}"]']) == [URL_A, URL_B]


def test_the_flag_repeated_is_the_same_as_one_json_list(tmp_path):
    a = url_file(tmp_path, "a.txt", URL_A)
    b = url_file(tmp_path, "b.txt", URL_B)

    assert _resolve_urls(None, [str(a), str(b)]) == _resolve_urls(None, [f'["{a}","{b}"]'])


def test_one_file_is_the_degenerate_case_not_a_special_one(tmp_path):
    a = url_file(tmp_path, "a.txt", URL_A)

    assert _resolve_urls(None, [str(a)]) == [URL_A]


def test_url_and_url_files_add_up(tmp_path):
    """Both are explicit operator intent, so the run imports everything that was named."""
    b = url_file(tmp_path, "b.txt", URL_B)

    assert _resolve_urls(URL_A, [str(b)]) == [URL_A, URL_B]


def test_the_environment_is_a_fallback_not_an_extra_url(tmp_path, monkeypatch):
    """A URL exported into a shell must never silently join a run that named its own -- here that
    would be one more import of controlled-access data than the operator asked for."""
    monkeypatch.setenv(URL_ENV_VAR, URL_ENV)
    a = url_file(tmp_path, "a.txt", URL_A)

    assert _resolve_urls(None, [str(a)]) == [URL_A]
    assert _resolve_urls(URL_A, None) == [URL_A]
    assert _resolve_urls(None, None) == [URL_ENV], "used when neither flag was passed"


def test_no_url_anywhere_is_a_usage_error():
    with pytest.raises(typer.BadParameter, match="No pre-signed URL"):
        _resolve_urls(None, None)


def test_an_empty_url_file_is_rejected_rather_than_importing_nothing(tmp_path):
    empty = tmp_path / "empty.txt"
    empty.write_text("   \n")

    with pytest.raises(typer.BadParameter, match="is empty"):
        _resolve_urls(None, [str(empty)])


def test_a_missing_url_file_names_the_path_it_could_not_read(tmp_path):
    with pytest.raises(typer.BadParameter, match="could not read"):
        _resolve_urls(None, [str(tmp_path / "nope.txt")])


def test_a_malformed_json_list_is_a_usage_error_not_a_path_named_after_it():
    with pytest.raises(typer.BadParameter, match="does not parse"):
        _resolve_urls(None, ['["./a.txt", "./b.txt"'])


def test_a_json_scalar_is_rejected_as_not_a_list_of_paths():
    with pytest.raises(typer.BadParameter, match="JSON list of file paths"):
        _resolve_urls(None, ["[1, 2]"])
