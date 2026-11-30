# Define here the models for your spider middleware
#
# See documentation in:
# https://docs.scrapy.org/en/latest/topics/spider-middleware.html

import asyncio
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import logging
import time

from scrapy import signals
from scrapy.downloadermiddlewares.retry import RetryMiddleware
from scrapy.exceptions import IgnoreRequest
from scrapy.utils.response import response_status_message

# useful for handling different item types with a single interface
from itemadapter import ItemAdapter

logger = logging.getLogger(__name__)


def _parse_retry_after(header_value):
    """Parse an HTTP Retry-After header (seconds or HTTP-date) into delay seconds."""
    if not header_value:
        return None
    raw = header_value.decode("latin1").strip() if isinstance(header_value, bytes) else str(header_value).strip()
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        target = parsedate_to_datetime(raw)
        if target.tzinfo is None:
            target = target.replace(tzinfo=timezone.utc)
        return max(0.0, (target - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError):
        return None


class RateLimitBackoffRetryMiddleware(RetryMiddleware):
    """
    RetryMiddleware extension for rate-limited APIs (HTTP 429).

    - Pauses all outgoing requests for ``Retry-After`` (if sent) or exponential
      backoff (``RETRY_429_BASE_DELAY * 2**(attempt-1)``, capped at
      ``RETRY_429_MAX_DELAY``).
    - Tracks consecutive 429 responses globally; resets on any HTTP 200.
    - Once ``RETRY_TIMES`` retries are exhausted, blocks any further outgoing
      requests and returns the final 429 response to the spider so it can exit
      cleanly via ``CloseSpider``.
    """

    def __init__(self, settings):
        super().__init__(settings)
        self.backoff_base = settings.getfloat("RETRY_429_BASE_DELAY", 10.0)
        self.backoff_max = settings.getfloat("RETRY_429_MAX_DELAY", 120.0)
        self._consecutive_429 = 0
        self._backoff_until = 0.0
        self._stopping = False

    async def process_request(self, request):
        if self._stopping:
            raise IgnoreRequest("Rate limited (HTTP 429); spider is shutting down")

        while True:
            remaining = self._backoff_until - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(remaining)
            if self._stopping:
                raise IgnoreRequest("Rate limited (HTTP 429); spider is shutting down")

        return None

    async def process_response(self, request, response):
        if request.meta.get("dont_retry", False):
            return response

        if response.status == 429:
            self._consecutive_429 += 1
            max_retry_times = request.meta.get("max_retry_times", self.max_retry_times)

            if self._consecutive_429 <= max_retry_times:
                retry_after = _parse_retry_after(response.headers.get(b"Retry-After"))
                if retry_after is not None:
                    delay = min(retry_after, self.backoff_max)
                else:
                    delay = min(
                        self.backoff_base * (2 ** (self._consecutive_429 - 1)),
                        self.backoff_max,
                    )

                self._backoff_until = max(self._backoff_until, time.monotonic() + delay)
                logger.warning(
                    "HTTP 429 on %s (retry %d/%d) — backing off %.1fs before retrying",
                    request.url,
                    self._consecutive_429,
                    max_retry_times,
                    delay,
                )

                reason = response_status_message(response.status)
                return self._retry(request, reason) or response

            self._stopping = True
            logger.error(
                "HTTP 429 persisted after %d retries on %s — stopping spider",
                max_retry_times,
                request.url,
            )
            return response

        if response.status == 200:
            self._consecutive_429 = 0

        if response.status in self.retry_http_codes:
            reason = response_status_message(response.status)
            return self._retry(request, reason) or response

        return response


class GreekresdataSpiderMiddleware:
    # Not all methods need to be defined. If a method is not defined,
    # scrapy acts as if the spider middleware does not modify the
    # passed objects.

    @classmethod
    def from_crawler(cls, crawler):
        # This method is used by Scrapy to create your spiders.
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_spider_input(self, response, spider):
        # Called for each response that goes through the spider
        # middleware and into the spider.

        # Should return None or raise an exception.
        return None

    def process_spider_output(self, response, result, spider):
        # Called with the results returned from the Spider, after
        # it has processed the response.

        # Must return an iterable of Request, or item objects.
        for i in result:
            yield i

    def process_spider_exception(self, response, exception, spider):
        # Called when a spider or process_spider_input() method
        # (from other spider middleware) raises an exception.

        # Should return either None or an iterable of Request or item objects.
        pass

    async def process_start(self, start):
        # Called with an async iterator over the spider start() method or the
        # matching method of an earlier spider middleware.
        async for item_or_request in start:
            yield item_or_request

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)


class GreekresdataDownloaderMiddleware:
    # Not all methods need to be defined. If a method is not defined,
    # scrapy acts as if the downloader middleware does not modify the
    # passed objects.

    @classmethod
    def from_crawler(cls, crawler):
        # This method is used by Scrapy to create your spiders.
        s = cls()
        crawler.signals.connect(s.spider_opened, signal=signals.spider_opened)
        return s

    def process_request(self, request, spider):
        # Called for each request that goes through the downloader
        # middleware.

        # Must either:
        # - return None: continue processing this request
        # - or return a Response object
        # - or return a Request object
        # - or raise IgnoreRequest: process_exception() methods of
        #   installed downloader middleware will be called
        return None

    def process_response(self, request, response, spider):
        # Called with the response returned from the downloader.

        # Must either;
        # - return a Response object
        # - return a Request object
        # - or raise IgnoreRequest
        return response

    def process_exception(self, request, exception, spider):
        # Called when a download handler or a process_request()
        # (from other downloader middleware) raises an exception.

        # Must either:
        # - return None: continue processing this exception
        # - return a Response object: stops process_exception() chain
        # - return a Request object: stops process_exception() chain
        pass

    def spider_opened(self, spider):
        spider.logger.info("Spider opened: %s" % spider.name)
