from elasticsearch import Elasticsearch, helpers
from elasticsearch.helpers import BulkIndexError
from fs2elastic.typings import Config
import time


def get_es_connection(config: Config) -> Elasticsearch:
    """
    The function `get_es_connection` creates and returns an Elasticsearch client connection using the
    provided configuration settings.

    :param config: The `config` parameter is an object of type `Config` that contains the configuration
    settings needed to establish a connection to Elasticsearch. It likely includes the following
    attributes:
    :type config: Config
    :return: The function `get_es_connection` is returning an Elasticsearch client object that is
    connected to the Elasticsearch cluster using the provided configuration settings such as hosts,
    authentication credentials, timeout, SSL certificates, and certificate verification settings.
    """
    es_client = Elasticsearch(
        hosts=config.es_hosts,
        basic_auth=(config.es_username, config.es_password),
        request_timeout=config.es_timeout,
        ca_certs=config.es_ssl_ca,
        verify_certs=config.es_verify_certs,
    )
    return es_client


def put_es_bulk(
    config: Config, actions, es_client=None, ignore_missing_deletes: bool = False
) -> int:
    """
    The `put_es_bulk` function send bulk actions to Elasticsearch with specified parameters with retry functionality.

    :param config: The `config` parameter is an object of type `Config` that is passed to the
    `put_es_bulk` function. This object likely contains configuration settings or parameters needed to
    establish a connection to an Elasticsearch (ES) server
    :type config: Config
    :param actions: The `actions` parameter in the `put_es_bulk` function is a list of actions to be
    performed in Elasticsearch. Each action in the list represents a single operation to be executed in
    Elasticsearch, such as indexing, updating, or deleting a document. These actions are typically
    formatted as dictionaries following the Elasticsearch
    """
    # Keep actions reusable because a failed bulk request may have already sent
    # some items; replaying the same IDs is safe and completes the chunk.
    actions = list(actions)
    last_error = None
    attempts = config.es_max_retries + 1
    for attempt in range(1, attempts + 1):
        owns_client = es_client is None
        client = get_es_connection(config) if owns_client else es_client
        try:
            if ignore_missing_deletes:
                helpers.bulk(client=client, actions=actions, ignore_status=(404,))
            else:
                helpers.bulk(client=client, actions=actions)
            return attempt - 1
        except BulkIndexError as error:
            # BulkIndexError means Elasticsearch received the request but
            # rejected one or more individual documents. Replaying the same
            # documents cannot fix mapping or validation errors, so surface
            # the item-level reasons immediately instead of retrying the batch.
            details = []
            for item in error.errors[:10]:
                operation, result = next(iter(item.items()))
                reason = result.get("error", {})
                if isinstance(reason, dict):
                    reason_text = reason.get("reason") or str(reason)
                    error_type = reason.get("type")
                    if error_type:
                        reason_text = f"{error_type}: {reason_text}"
                else:
                    reason_text = str(reason)
                details.append(
                    f"operation={operation} id={result.get('_id')} "
                    f"status={result.get('status')} reason={reason_text}"
                )
            remaining = len(error.errors) - len(details)
            summary = "; ".join(details)
            if remaining:
                summary += f"; and {remaining} more rejected document(s)"
            raise RuntimeError(
                f"Elasticsearch rejected {len(error.errors)} bulk document(s): {summary}"
            ) from error
        except Exception as error:
            last_error = error
        finally:
            if owns_client:
                client.close()

        if attempt < attempts:
            time.sleep(min(2 ** (attempt - 1), 10))

    raise RuntimeError(
        f"Elasticsearch bulk indexing failed after {attempts} attempt(s): {last_error}"
    ) from last_error
