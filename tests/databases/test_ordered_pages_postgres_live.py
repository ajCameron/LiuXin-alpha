"""Page through text on real PostgreSQL, which has no search-key function to order by."""

from LiuXin_alpha.databases.ordered_pages import (
    PageRequest,
    count_linked,
    read_ordered_page,
)
from tests.databases.test_transaction_ownership_postgres_live import (
    pg_database as pg_database,
)


def test_postgres_pages_order_filter_and_count(pg_database):
    db, _, _ = pg_database
    macros = db.macros
    titles = ["beta", "Alpha", "Émile", "alpha", "Zeta"]
    works = [macros.insert_row("works", {"work_title": title}) for title in titles]
    tag = macros.insert_row("tags", {"tag": "Few"})
    unused = macros.insert_row("tags", {"tag": "None"})
    for place, work in enumerate((works[0], works[3])):
        macros.insert_row(
            "tag_work_links",
            {
                "tag_work_link_tag_id": tag,
                "tag_work_link_work_id": work,
                "tag_work_link_priority": place,
            },
        )
    link = db.driver_wrapper.get_link_spec("tags", "works")

    def page(**options):
        found = read_ordered_page(
            macros, PageRequest("works", "work_title", **options)
        )
        return [titles[works.index(row_id)] for row_id in found.ids], found.total

    assert page() == (["Alpha", "alpha", "beta", "Zeta", "Émile"], 5)
    assert page(limit=2, offset=1, descending=True) == (["Zeta", "beta"], 5)
    assert page(order="id", limit=2) == (titles[:2], 5)
    assert page(linked=(link, tag)) == (["alpha", "beta"], 2)
    assert page(
        read=("work_title",), matches=lambda values: "A" in values[0], limit=5
    ) == (["Alpha"], 1)
    popular = read_ordered_page(
        macros,
        PageRequest("tags", "tag", order="links", counted=link, descending=True),
    )
    assert popular.ids == (tag, unused)
    assert count_linked(macros, link, popular.ids) == {tag: 2, unused: 0}
