from datetime import datetime
from urllib.parse import urlencode
from elasticsearch.exceptions import RequestError
from elasticsearch import Elasticsearch

BLOCK_WRITE_TRUE = {"settings": {"index.blocks.write": True}}
BLOCK_WRITE_FALSE = {"settings": {"index.blocks.write": False}}
SKIP_IN_PATH = ["", None, "None"]


def _format_query_value(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple, set)):
        return ",".join(str(v) for v in value)
    return str(value)


def search(
    es, body=None, index="", doc_type=None, params=None, headers=None, path=None, **kwargs
):
    """customized search for elastic endpoints that are published in a path"""
    query = dict(params) if isinstance(params, dict) else {}
    for k, v in kwargs.items():
        if v is not None:
            query[k] = v
    # from is a reserved word so it cannot be used, use from_ instead
    if "from_" in query:
        query["from"] = query.pop("from_")

    path = f"{path}/{index}"
    path = "/".join(
        [part for part in path.split("/") if part not in SKIP_IN_PATH]
    )
    full_path = f"/{path}/_search"
    if query:
        encoded = urlencode({k: _format_query_value(v) for k, v in query.items()})
        full_path = f"{full_path}?{encoded}"

    req_headers = {"Accept": "application/json"}
    if body is not None:
        req_headers["Content-Type"] = "application/json"
    if headers:
        req_headers.update(headers)
    return es.transport.perform_request(
        "POST", full_path, body=body, headers=req_headers
    ).body


def backup_index(es, index, sufix="backup"):
    bu_index = f"{index}_{sufix}"
    bu_alias = f"{index}_backups"
    es.indices.put_settings(index=index, settings=BLOCK_WRITE_TRUE["settings"])
    es.indices.clone(index=index, target=bu_index, timeout="60s")
    es.indices.put_settings(index=index, settings=BLOCK_WRITE_FALSE["settings"])
    es.indices.put_alias(index=bu_index, name=bu_alias)


def update_index_ts(es, index):
    now = int(datetime.now().timestamp() * 1000)
    ts_alias = f"updated_at_{now}"
    aliases = (
        es.indices.get_alias(index=index).get(index, {}).get("aliases", {}).keys()
    )
    print(aliases)
    for alias in aliases:
        if alias.startswith("updated_at_"):
            print("remove_alias")
            es.indices.delete_alias(index=index, name=alias)
    es.indices.put_alias(index=index, name=ts_alias)


def backup_indices(es, indices, cnt=3):
    now = datetime.now()
    ts = now.strftime("%Y_%m_%d_%H_%M_%S")
    for index in indices:
        update_index_ts(es, index)
        backup_index(es, index, ts)
        delete_old_indeces_for_index(es, index, cnt)


def create_index(es, index, mapping, settings, add_embedding=False):
    if add_embedding:
        mapping["embedding"] = {"type": "dense_vector", "dims": 768}
    try:
        es.indices.create(
            index=index,
            mappings={"properties": mapping},
            settings=settings,
        )
    except RequestError as e:
        if e.error == "resource_already_exists_exception":
            print("Index already exists")
        else:
            raise e
    return True


def get_docs(
    es, index=None, query=None, _source=None, path=None, scroll_size=500
):
    data = search(
        es=es,
        path=path,
        index=index,
        scroll="2m",
        size=scroll_size,
        body=query,
        _source=_source,
    )
    sid = data.get("_scroll_id", None)
    scroll_size = len(data["hits"]["hits"])
    while scroll_size > 0:
        "Scrolling..."
        print("scroll")
        for item in data["hits"]["hits"]:
            yield (item)
        if sid is None:
            scroll_size = 0
        else:
            data = es.scroll(scroll_id=sid, scroll="2m")

            sid = data["_scroll_id"]

            # Get the number of results that returned in the last scroll
            scroll_size = len(data["hits"]["hits"])


def get_doc_by_id(
    es,
    item,
    path=None,
    index=None,
    headers=None,
    params=None,
    field=None,
    excludes=None,
):
    try:
        if field is None:
            res = es.get(index=index, id=item)
        else:
            query = {"query": {"bool": {"must": [{"match": {}}]}}}
            query["query"]["bool"]["must"][0]["match"][field] = item
            if excludes:
                query["_source"] = {"excludes": excludes}
            print(query)
            res = search(es=es, path=path, body=query)
            print(res)
            res = res["hits"]["hits"][0]
    except Exception as e:
        print("EXCEPTION:")
        print(item)
        print(e)
        return None

    doc = res["_source"]
    return doc


def delete_index(es, index):
    es.options(ignore_status=[400, 404]).indices.delete(index=index)


def get_backups_for_index(es, index):
    bu_alias = f"{index}_backups"
    indices = []
    if es.indices.exists_alias(name=bu_alias):
        bu_indices = es.indices.get(index=bu_alias)
        for idx in bu_indices.keys():
            indices.append(
                {
                    "index": idx,
                    "creation_date": bu_indices[idx]["settings"]["index"][
                        "creation_date"
                    ],
                }
            )
    indices = sorted(indices, key=lambda d: d["creation_date"], reverse=True)
    return indices


def delete_old_indeces_for_index(es, index, cnt=3):
    bu_indices = get_backups_for_index(es, index)
    for idx in bu_indices[cnt:]:
        delete_index(es, idx["index"])


def delete_doc(es, index, doc_id):
    es.delete(index=index, id=doc_id)


def create_raw_index(variables):
    es = elastic_connection(variables)

    elastic_raw_mapping = variables.get("elastic_raw_mapping", None)
    elastic_settings = variables.get("elastic_settings", None)
    elastic = variables.get("elastic", None)
    create_index(
        es,
        index=elastic["raw_index"],
        mapping=elastic_raw_mapping,
        settings=elastic_settings,
    )


def create_search_index(variables):
    es = elastic_connection(variables)

    elastic_search_mapping = variables.get("elastic_mapping", None)
    elastic_settings = variables.get("elastic_settings", None)
    elastic = variables.get("elastic", None)
    create_index(
        es,
        index=elastic["searchui_target_index"],
        mapping=elastic_search_mapping,
        settings=elastic_settings,
    )

def create_status_index(variables):
    es = elastic_connection(variables)
    elastic_settings = variables.get("elastic_settings", None)
    elastic = variables.get("elastic", None)
    elastic_status_mapping = {'next_execution_date_ts':{"type": "long"}, 'start_time_ts':{"type": "long"}}
    create_index(
        es,
        index=f'status_{elastic["searchui_target_index"]}',
        mapping=elastic_status_mapping,
        settings=elastic_settings,
    )

def elastic_connection(variables):
    elastic = variables.get("elastic", None)
    host = elastic["host"]
    port = elastic["port"]
    if not host.startswith(("http://", "https://")):
        host = f"http://{host}"
    es = Elasticsearch([f"{host}:{port}"], request_timeout=60)
    return es


def get_all_ids_with_error(v):
    es = elastic_connection(v)
    elastic_conf = v.get("elastic")
    query = {"query": {"bool": {"must": [{"exists": {"field": "errors"}}]}}}
    docs = get_docs(
        es,
        index=elastic_conf.get("raw_index"),
        _source=["site_id", "id", "modified", "errors"],
        query=query,
    )

    docs_dict = {}
    for doc in docs:
        docs_dict[doc["_source"]["id"]] = {
            "modified": doc["_source"]["modified"],
            "errors": doc["_source"].get("errors", []),
        }
    return docs_dict

def get_all_ids_from_raw_for_site_with_types(v, site, types):
    es = elastic_connection(v)
    elastic_conf = v.get("elastic")
    query = {
        "query": {
            "bool": {
                "must": [
                    {"match": {"site_id": site}},
                    {
                        "terms": {
                            "@type": types
                        }
                    }
                    ],
                "must_not": [],
                "should": [],
            }
        }
    }
    print(query)
    docs = get_docs(
        es,
        index=elastic_conf.get("raw_index"),
        _source=["site_id", "id", "modified", "errors"],
        query=query,
    )
    print("HERE!!!")
    print(docs)
    docs_dict = {}
    for doc in docs:
        docs_dict[doc["_source"]["id"]] = {
            "modified": doc["_source"]["modified"],
            "errors": doc["_source"].get("errors", []),
        }
    print(docs_dict)
    return docs_dict


def get_all_ids_from_raw_for_site(v, site):
    es = elastic_connection(v)
    elastic_conf = v.get("elastic")
    query = {
        "query": {
            "bool": {
                "must": [{"match": {"site_id": site}}],
                "must_not": [],
                "should": [],
            }
        },
        "sort": ["_doc"]
    }
    docs = get_docs(
        es,
        index=elastic_conf.get("raw_index"),
        _source=["site_id", "id", "modified", "errors"],
        query=query,
    )

    docs_dict = {}
    for doc in docs:
        docs_dict[doc["_source"]["id"]] = {
            "modified": doc["_source"]["modified"],
            "errors": doc["_source"].get("errors", []),
        }
    return docs_dict

def get_all_docs_from_raw_for_site(v, site):
    es = elastic_connection(v)
    elastic_conf = v.get("elastic")
    query = {
        "query": {
            "bool": {
                "must": [{"match": {"site_id": site}}],
                "must_not": [],
                "should": [],
            }
        }
    }
    docs = get_docs(
        es,
        index=elastic_conf.get("raw_index"),
        query=query,
    )
    docs_dict = {}
    for doc in docs:
        docs_dict[doc["_source"]["id"]] = doc["_source"]
    return docs_dict



def get_all_ids_from_raw(v):
    es = elastic_connection(v)
    elastic_conf = v.get("elastic")
    query = {"query": {"bool": {"must": [], "must_not": [], "should": []}}}
    docs = get_docs(
        es,
        index=elastic_conf.get("raw_index"),
        _source=["site_id", "id", "modified", "errors"],
        query=query,
    )

    docs_dict = {}
    print("raw ids")
    for doc in docs:
        print(doc["_source"]["id"])
        docs_dict[doc["_source"]["id"]] = {
            "modified": doc.get("_source", {}).get("modified"),
            "site_id": doc.get("_source", {}).get("site_id"),
            "errors": doc.get("_source", {}).get("errors", []),
        }
    return docs_dict


def get_all_ids_from_searchui(v):
    es = elastic_connection(v)
    elastic_conf = v.get("elastic")
    query = {"query": {"bool": {"must": [], "must_not": [], "should": []}}}
    docs = get_docs(
        es,
        index=elastic_conf.get("searchui_target_index"),
        _source=["site_id", "id", "modified", "errors", "exclude_from_globalsearch"],
        query=query,
    )

    docs_dict = {}
    print("searchui ids")
    for doc in docs:
        print(doc["_source"]["id"])
        docs_dict[doc["_source"]["id"]] = {
            "modified": doc.get("_source", {}).get("modified"),
            "errors": doc.get("_source", {}).get("errors", []),
            "exclude_from_globalsearch": doc.get("_source", {}).get("exclude_from_globalsearch"),
        }
    return docs_dict


def get_doc_from_raw_idx(v, doc_id):
    es = elastic_connection(v)
    elastic_conf = v.get("elastic")
    try:
        res = es.get(index=elastic_conf["raw_index"], id=doc_id)
    except Exception:
        return None

    doc = {
        "raw_value": res["_source"]["raw_value"],
        "web_html": res["_source"].get("web_html", ""),
        "pdf_text": res["_source"].get("pdf_text", ""),
        "_source": res["_source"],
    }

    return doc
