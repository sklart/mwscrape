# Copyright (C) 2013-2014 Igor Tkach
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.

import argparse
import builtins
import fcntl
import hashlib
import os
import random
import socket
import tempfile
import time
import traceback

import urllib.parse

from urllib.parse import urlparse
from urllib.parse import urlunparse
from collections import namedtuple
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from multiprocessing import RLock
from multiprocessing.pool import ThreadPool
from threading import Event
from contextlib import contextmanager

import couchdb
import mwclient
import mwclient.page
import mwclient.client
import pylru
import requests

import _thread


OUTPUT_LOCK = RLock()
CHECKPOINT_VERSION = 2


class RemoteRequestAborted(RuntimeError):
    """A worker stopped before another request after a remote hard stop."""


class RemoteRequestStop:
    def __init__(self):
        self._event = Event()
        self._lock = RLock()
        self._status = None

    def check(self):
        if self._event.is_set():
            raise RemoteRequestAborted(
                f"HTTP {self._status} encountered by another worker; "
                "stopping before another request"
            )

    def stop(self, status):
        with self._lock:
            if not self._event.is_set():
                self._status = status
                self._event.set()


def retry_after_hint(headers):
    """Return a safe, normalized server backoff hint for scraper logs."""
    value = headers.get("Retry-After")
    if not isinstance(value, str) or len(value) > 64:
        return None
    value = value.strip()
    if value.isascii() and value.isdecimal() and len(value) <= 7:
        return f"{int(value)} seconds"
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError, IndexError):
        return None
    if when.tzinfo is None:
        return None
    return when.astimezone(timezone.utc).isoformat()


def resume_start_page(session_doc, explicit_start=None):
    """Replay legacy sessions whose checkpoint could run ahead of workers."""
    if explicit_start:
        return explicit_start, False
    if session_doc.get("checkpoint_version") == CHECKPOINT_VERSION:
        return session_doc.get("last_page_name"), False
    return None, True


def process_pages(pages, process, update_session, workers=0):
    """Checkpoint only the contiguous prefix whose page work has completed."""
    def process_and_name(page):
        process(page)
        return page.name

    if workers:
        with ThreadPool(processes=workers) as pool:
            # imap yields results in input order, even if later workers finish
            # first. A failed page therefore cannot be skipped on resume.
            for title in pool.imap(process_and_name, pages):
                update_session(title)
    else:
        for page in pages:
            process(page)
            update_session(page.name)


def print(*args, **kwargs):
    """Keep scraper output from concurrent page workers on complete lines."""
    with OUTPUT_LOCK:
        builtins.print(*args, **kwargs)


def fix_server_url(general_siteinfo):
    """
    Get server url from siteinfo's 'general' dict,
    add http if scheme is missing. This will also modify
    given dictionary.

    >>> general_siteinfo = {'server': '//simple.wikipedia.org'}
    >>> fix_server_url(general_siteinfo)
    'http://simple.wikipedia.org'
    >>> general_siteinfo
    {'server': 'http://simple.wikipedia.org'}

    >>> fix_server_url({'server': 'https://en.wikipedia.org'})
    'https://en.wikipedia.org'

    >>> fix_server_url({})
    ''

    """
    server = general_siteinfo.get("server", "")
    if server:
        p = urlparse(server)
        if not p.scheme:
            server = urlunparse(
                urllib.parse.ParseResult(
                    "http", p.netloc, p.path, p.params, p.query, p.fragment
                )
            )
            general_siteinfo["server"] = server
    return server


def read_api(site, action, **kwargs):
    # cppreference's current API returns an HTML page for POST requests, while
    # its read-only GET API returns the expected JSON response.
    if site.host in {"en.cppreference.com", "ru.cppreference.com"}:
        kwargs["http_method"] = "GET"
    return site.api(action, **kwargs)


def configure_cppreference_listing(pages):
    """Keep the standard image fields in an order accepted by ru.cppreference."""
    def load_chunk():
        pages.args["iiprop"] = "url|timestamp|user|comment|size|sha1|metadata|archivename"
        return mwclient.listing.List.load_chunk(pages)

    pages.load_chunk = load_chunk
    return pages


def update_siteinfo(site, couch_server, db_name):
    try:
        siteinfo_db = couch_server.create("siteinfo")
    except couchdb.PreconditionFailed:
        siteinfo_db = couch_server["siteinfo"]

    siteinfo = read_api(
        site,
        "query",
        meta="siteinfo",
        siprop="general|interwikimap|rightsinfo|statistics|namespaces",
    )["query"]

    fix_server_url(siteinfo["general"])

    siteinfo.pop("userinfo", None)

    siteinfo_doc = siteinfo_db.get(db_name)

    if siteinfo_doc:
        siteinfo_doc.update(siteinfo)
    else:
        siteinfo_doc = siteinfo

    siteinfo_db[db_name] = siteinfo_doc


def parse_args():
    argparser = argparse.ArgumentParser()
    argparser.add_argument(
        "site",
        nargs="?",
        help=("MediaWiki site to scrape (host name), " "e.g. en.wikipedia.org"),
    )
    argparser.add_argument(
        "--site-path",
        default="/w/",
        help=("MediaWiki site API path" "Default: %(default)s"),
    )
    argparser.add_argument(
        "--site-ext",
        default=".php",
        help=("MediaWiki site API script extension" "Default: %(default)s"),
    )
    argparser.add_argument(
        "-c",
        "--couch",
        help=("CouchDB server URL. " "Default: %(default)s"),
        default="http://localhost:5984",
    )
    argparser.add_argument(
        "--db",
        help=(
            "CouchDB database name. "
            "If not specified, the name will be "
            "derived from Mediawiki host name."
        ),
        default=None,
    )
    argparser.add_argument(
        "--titles",
        nargs="+",
        help=(
            "Download article pages with "
            "these names (titles). "
            "It name starts with @ it is "
            "interpreted as name of file containing titles, "
            "one per line, utf8 encoded."
        ),
    )
    argparser.add_argument(
        "--start", help=("Download all article pages " "beginning with this name")
    )
    argparser.add_argument(
        "--changes-since",
        help=(
            "Download all article pages "
            "that change since specified time. "
            "Timestamp format is yyyymmddhhmmss. "
            "See https://www.mediawiki.org/wiki/Timestamp. "
            "Hours, minutes and seconds can be omited"
        ),
    )
    argparser.add_argument(
        "--recent-days",
        type=int,
        default=1,
        help=("Number of days to look back for recent changes"),
    )
    argparser.add_argument(
        "--recent",
        action="store_true",
        help=("Download recently changed articles only"),
    )
    argparser.add_argument(
        "--timeout",
        default=30.0,
        type=float,
        help=("Network communications timeout. " "Default: %(default)ss"),
    )
    argparser.add_argument(
        "--max-retries",
        default=25,
        type=int,
        help="Maximum mwclient retries per API request. Default: %(default)s",
    )
    argparser.add_argument(
        "--retry-timeout",
        default=30,
        type=int,
        help="Seconds added to each retry wait. Default: %(default)s",
    )
    argparser.add_argument(
        "-S",
        "--siteinfo-only",
        action="store_true",
        help=("Fetch or update siteinfo, then exit"),
    )
    argparser.add_argument(
        "-r",
        "--resume",
        nargs="?",
        default="",
        metavar="SESSION ID",
        help=(
            "Resume previous scrape session. "
            "This relies on stats saved in "
            "mwscrape database."
        ),
    )
    argparser.add_argument(
        "--sessions-db-name",
        default="mwscrape",
        help=(
            "Name of database where " "session info is stored. " "Default: %(default)s"
        ),
    )
    argparser.add_argument(
        "--desc", action="store_true", help=("Request all pages in descending order")
    )

    argparser.add_argument(
        "--delete-not-found",
        action="store_true",
        help=("Remove non-existing pages from the database"),
    )

    argparser.add_argument(
        "--speed", type=int, choices=range(0, 6), default=0, help=("Scrape speed")
    )

    argparser.add_argument(
        "--delay",
        type=float,
        default=0,
        help=(
            "Pause before requesting rendered article "
            "for this many seconds. Default: %(default)s."
            "Some sites limit request rate so that even "
            "single-threaded, request-at-a-time scrapes are too fast"
            "and additional delay needs to be introduced"
        ),
    )

    argparser.add_argument(
        "--namespace",
        type=int,
        default=0,
        help=("ID of MediaWiki namespace to " "scrape. Default: %(default)s"),
    )

    argparser.add_argument(
        "--user-agent",
        type=str,
        default=None,
        help=("HTTP user agent string. Default: %s" % mwclient.client.USER_AGENT),
    )

    argparser.add_argument(
        "--stop-on-error",
        action="store_true",
        help="Stop instead of continuing after an article request or storage error",
    )

    return argparser.parse_args()


SHOW_FUNC = r"""
function(doc, req)
{
  var r = /href="\/wiki\/(.*?)"/gi;
  var replace = function(match, p1, offset, string) {
    return 'href="' + p1.replace(/_/g, ' ') + '"';
  };
  return doc.parse.text['*'].replace(r, replace);
}
"""


def set_show_func(db, show_func=SHOW_FUNC, force=False):
    design_doc = db.get("_design/w", {})
    shows = design_doc.get("shows", {})
    if force or not shows.get("html"):
        shows["html"] = show_func
        design_doc["shows"] = shows
        db["_design/w"] = design_doc


Redirect = namedtuple("Redirect", "page fragment")


def redirects_to(site, from_title):
    """Same as mwclient.page.Page.redirects_to except it returns page and fragment
    in a named tuple instead of just target page
    """
    info = read_api(site, "query", prop="pageprops", titles=from_title, redirects="")["query"]
    # MediaWiki normalizes titles (including non-breaking spaces) before
    # reporting the source of a redirect. Compare against that normalized
    # source, not the spelling passed to the API.
    source_title = from_title
    for change in info.get("normalized", ()):
        if change["from"] == source_title:
            source_title = change["to"]
    if "redirects" in info:
        for page in info["redirects"]:
            if page["from"] == source_title:
                # Some wikis emit a malformed redirect with an empty target
                # but still have parseable content at the source title.
                if not page.get("to"):
                    return None
                return Redirect(
                    page=mwclient.page.Page(site, page["to"]),
                    fragment=page.get("tofragment", ""),
                )
        return None
    return None


def scheme_and_host(site_host):
    p = urlparse(site_host)
    scheme = p.scheme if p.scheme else "https"
    host = p.netloc if p.scheme else site_host
    return scheme, host


def mkcouch(url):
    parsed = urlparse(url)
    server_url = parsed.scheme + "://" + parsed.netloc
    server = couchdb.Server(server_url)
    user = parsed.username
    password = parsed.password
    if password:
        print("Connecting %s as user %s" % (server.resource.url, user))
        server.resource.credentials = (user, password)
    return server


@contextmanager
def flock(path):
    with open(path, "w") as lock_fd:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except IOError as ex:
            if ex.errno == 11:
                print(
                    "Scrape for this host is already in progress. "
                    "Use --speed option instead of starting multiple processes."
                )
                raise SystemExit(1) from ex
            raise
        try:
            yield
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)


def fmt_mw_tms(dt):
    return datetime.strftime(dt, "%Y%m%d%H%M%S")


def main():
    args = parse_args()
    full_listing = not (args.titles or args.changes_since or args.recent)

    if args.max_retries < 0 or args.retry_timeout < 0:
        raise ValueError("Retry limits must be non-negative")

    socket.setdefaulttimeout(args.timeout)

    couch_server = mkcouch(args.couch)

    sessions_db_name = args.sessions_db_name
    try:
        sessions_db = couch_server.create(sessions_db_name)
    except couchdb.PreconditionFailed:
        sessions_db = couch_server[sessions_db_name]

    if args.resume or args.resume is None:
        session_id = args.resume
        if session_id is None:
            current_doc = sessions_db["$current"]
            session_id = current_doc["session_id"]
        print("Resuming session %s" % session_id)
        session_doc = sessions_db[session_id]
        site_host = session_doc["site"]
        scheme, host = scheme_and_host(site_host)
        db_name = session_doc["db_name"]
        session_doc["resumed_at"] = datetime.now(timezone.utc).isoformat()
        if full_listing:
            start_page_name, legacy_checkpoint = resume_start_page(session_doc, args.start)
            if legacy_checkpoint:
                print("Legacy checkpoint may include unfinished pages; re-enumerating from start")
            session_doc["last_page_name"] = start_page_name
            session_doc["checkpoint_version"] = CHECKPOINT_VERSION
        else:
            start_page_name = args.start
        if args.desc:
            descending = True
        else:
            descending = session_doc.get("descending", False)
        sessions_db[session_id] = session_doc
    else:
        site_host = args.site
        db_name = args.db
        start_page_name = args.start
        descending = args.desc
        if not site_host:
            print("Site to scrape is not specified")
            raise SystemExit(1)
        scheme, host = scheme_and_host(site_host)
        if not db_name:
            db_name = host.replace(".", "-")
        session_id = "-".join(
            (db_name, str(int(time.time())), str(int(1000 * random.random())))
        )
        print("Starting session %s" % session_id)
        sessions_db[session_id] = {
            "created_at": datetime.now(timezone.utc).isoformat(),
            "site": site_host,
            "db_name": db_name,
            "descending": descending,
            "checkpoint_version": CHECKPOINT_VERSION,
        }
        current_doc = sessions_db.get("$current", {})
        current_doc["session_id"] = session_id
        sessions_db["$current"] = current_doc

    headers = {}
    if args.user_agent:
        headers = {"User-Agent": args.user_agent}
    site = mwclient.Site(
        host,
        path=args.site_path,
        ext=args.site_ext,
        scheme=scheme,
        custom_headers=headers,
        max_retries=args.max_retries,
        retry_timeout=args.retry_timeout,
    )

    update_siteinfo(site, couch_server, db_name)

    if args.siteinfo_only:
        return

    try:
        db = couch_server.create(db_name)
    except couchdb.PreconditionFailed:
        db = couch_server[db_name]

    set_show_func(db)

    def titles_from_args(titles):
        for title in titles:
            if title.startswith("@"):
                with open(os.path.expanduser(title[1:])) as f:
                    for line in f:
                        yield line.strip()
            else:
                yield title

    def recently_changed_pages(timestamp):
        changes = site.recentchanges(
            start=timestamp,
            namespace=0,
            toponly=1,
            type="edit|new",
            dir="newer",
            show="!minor|!redirect|!anon|!bot",
        )
        for page in changes:
            title = page.get("title")
            if title:
                doc = db.get(title)
                doc_revid = doc.get("parse", {}).get("revid") if doc else None
                revid = page.get("revid")
                if doc_revid == revid:
                    continue
                yield title

    page_list = mwclient.listing.PageList(site, namespace=args.namespace)

    if args.titles:
        pages = (page_list[title] for title in titles_from_args(args.titles))
    elif args.changes_since or args.recent:
        if args.recent:
            recent_days = args.recent_days
            changes_since = fmt_mw_tms(
                datetime.now(timezone.utc) - timedelta(days=recent_days)
            )
        else:
            changes_since = args.changes_since.ljust(14, "0")
        print("Getting recent changes (since %s)" % changes_since)
        pages = (page_list[title] for title in recently_changed_pages(changes_since))

    else:
        print("Starting at %s" % start_page_name)
        pages = site.allpages(
            start=start_page_name,
            namespace=args.namespace,
            dir="descending" if descending else "ascending",
            # WikiReality stalls part-way through 500-page generator responses;
            # its 50-page API responses complete reliably.
            api_chunk_size=50 if host == "wikireality.ru" else None,
        )
        if host == "ru.cppreference.com":
            pages = configure_cppreference_listing(pages)

    # threads are updating the same session document,
    # we don't want to have conflicts
    lock = RLock()
    remote_stop = RemoteRequestStop()

    def inc_count(count_name):
        with lock:
            session_doc = sessions_db[session_id]
            count = session_doc.get(count_name, 0)
            session_doc[count_name] = count + 1
            sessions_db[session_id] = session_doc

    def update_session(title):
        with lock:
            session_doc = sessions_db[session_id]
            session_doc["last_page_name"] = title
            session_doc["updated_at"] = datetime.now(timezone.utc).isoformat()
            sessions_db[session_id] = session_doc

    def process(page):
        remote_stop.check()
        title = page.name
        if not page.exists:
            remote_stop.check()
            print("Not found: %s" % title)
            inc_count("not_found")
            if args.delete_not_found:
                try:
                    del db[title]
                except couchdb.ResourceNotFound:
                    print("%s was not in the database" % title)
                except couchdb.ResourceConflict:
                    print("Conflict while deleting %s" % title)
                except Exception:
                    traceback.print_exc()
                else:
                    print("%s removed from the database" % title)
            return
        try:
            aliases = set()
            redirect_count = 0
            malformed_redirect = False
            while True:
                remote_stop.check()
                if not page.redirect:
                    break
                redirect_count += 1
                redirect_target = redirects_to(site, page.name)
                if redirect_target is None:
                    print("Malformed redirect target, parsing source: %s" % page.name)
                    malformed_redirect = True
                    break
                frag = redirect_target.fragment
                if frag:
                    alias = (title, frag)
                else:
                    alias = title
                aliases.add(alias)

                page = redirect_target.page
                print("%s ==> %s" % (title, page.name + (("#" + frag) if frag else "")))

                if redirect_count >= 10:
                    print("Too many redirect levels: %r" % aliases)
                    break

                title = page.name

            remote_stop.check()
            if page.redirect and not malformed_redirect:
                print("Failed to resolve redirect %s", title)
                inc_count("failed_redirect")
                return

            doc = db.get(title)
            if doc:
                current_aliases = set()
                for alias in doc.get("aliases", ()):
                    if isinstance(alias, list):
                        alias = tuple(alias)
                    current_aliases.add(alias)
                if not aliases.issubset(current_aliases):
                    merged_aliases = aliases | current_aliases
                    # remove aliases without fragment if one with fragment is present
                    # this is mostly to cleanup aliases in old scrapes
                    to_remove = set()
                    for alias in merged_aliases:
                        if isinstance(alias, tuple):
                            to_remove.add(alias[0])
                    merged_aliases = merged_aliases - to_remove
                    doc["aliases"] = list(merged_aliases)
                    db[title] = doc
                revid = doc.get("parse", {}).get("revid")
                if page.revision == revid:
                    print("%s is up to date (rev. %s), skipping" % (title, revid))
                    inc_count("up_to_date")
                    return
                inc_count("updated")
                print(
                    "[%s] rev. %s => %s %s"
                    % (
                        time.strftime("%x %X", (page.touched)) if page.touched else "?",
                        revid,
                        page.revision,
                        title,
                    )
                )
            if args.delay:
                time.sleep(args.delay)
            remote_stop.check()
            parse = read_api(site, "parse", page=title)
        except KeyboardInterrupt as kbd:
            print("Caught KeyboardInterrupt", kbd)
            _thread.interrupt_main()
        except couchdb.ResourceConflict:
            print("Update conflict, skipping: %s" % title)
            return
        except RemoteRequestAborted:
            raise
        except requests.exceptions.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status in (401, 403, 429):
                remote_stop.stop(status)
                print("HTTP %s while scraping %s; stopping to avoid further requests" % (status, title))
                if status == 429 and exc.response is not None:
                    hint = retry_after_hint(exc.response.headers)
                    if hint:
                        print("Server Retry-After: %s" % hint)
                raise
            with OUTPUT_LOCK:
                print("Failed to process %s:" % title)
                traceback.print_exc()
            inc_count("error")
            if args.stop_on_error:
                raise
            return
        except Exception:
            with OUTPUT_LOCK:
                print("Failed to process %s:" % title)
                traceback.print_exc()
            inc_count("error")
            if args.stop_on_error:
                raise
            return
        if doc:
            doc.update(parse)
        else:
            inc_count("new")
            doc = parse
            if aliases:
                doc["aliases"] = list(aliases)
        try:
            db[title] = doc
        except couchdb.ResourceConflict:
            print("Update conflict, skipping: %s" % title)
            return
        except Exception:
            with OUTPUT_LOCK:
                print("Error handling title %r" % title)
                traceback.print_exc()
            if args.stop_on_error:
                raise

    seen = pylru.lrucache(10000)

    def ipages(pages):
        for index, page in enumerate(pages):
            title = page.name
            print("%7s %s" % (index, title))
            if title in seen:
                print("Already saw %s, skipping" % (title,))
                continue
            seen[title] = True
            yield page

    with flock(
        os.path.join(
            tempfile.gettempdir(), hashlib.sha1(host.encode("utf-8")).hexdigest()
        )
    ):
        workers = args.speed * 2 if args.speed and not args.delay else 0
        checkpoint = update_session if full_listing else lambda title: None
        process_pages(ipages(pages), process, checkpoint, workers=workers)


if __name__ == "__main__":
    main()
