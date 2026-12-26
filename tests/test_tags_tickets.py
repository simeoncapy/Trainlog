"""Tags and tickets, on the website and as the mobile app reads and saves them (fromApp=true)."""

import json
import unittest
from unittest import mock
from datetime import date, timedelta

from src.pg import pg_session
from tests.harness import app, befriend, login, make_trip, make_user, trainlog


def make_tag(client, user, name="Winter", **fields):
    response = client.post(
        f"/u/{user}/submit_tag?fromApp=true",
        data={"name": name, "colour": "#3772ff", "type": "voyage", **fields},
    )
    assert response.status_code == 200, response.data
    return response.json["uid"]


def make_ticket(client, user, name="Pass", price=60, **fields):
    response = client.post(
        f"/u/{user}/save_ticket",
        data={"name": name, "price": price, "currency": "EUR", "purchasing_date": "2025-01-01", **fields},
    )
    assert response.status_code == 200, response.data
    return response.json["uid"]


def tags_of(client, user):
    return client.get(f"/u/{user}/tag_list?fromApp=true").json


def tickets_of(client, user):
    return client.get(f"/u/{user}/ticket_list?fromApp=true").json


def trip_tickets(trip_id):
    with app.app_context(), pg_session() as pg:
        return pg.execute(
            "SELECT ticket_ids FROM trips WHERE trip_id = :id", {"id": trip_id}
        ).scalar()


class Tags(unittest.TestCase):
    def setUp(self):
        self.alice, self.bob = make_user(), make_user()
        self.a, self.b = login(self.alice), login(self.bob)

    def act(self, client, user, path, **data):
        return client.post(f"/u/{user}/{path}?fromApp=true", data=data)

    def test_website_still_gets_pages(self):
        self.assertIn(b"<html", self.a.get(f"/u/{self.alice}/tag_list").data)
        data = {"name": "Web", "colour": "#000000", "type": "collection"}
        response = self.a.post(f"/u/{self.alice}/submit_tag", data=data)
        self.assertEqual(response.status_code, 302)
        self.assertTrue(response.location.endswith(f"/u/{self.alice}/tag_list"))
        tag = tags_of(self.a, self.alice)["tags"][0]["uid"]
        for path in (f"update_tag/{tag}", f"tag/{tag}/invite", f"delete_tag/{tag}"):
            with self.subTest(path=path):
                self.assertEqual(self.a.post(f"/u/{self.alice}/{path}", data=data).status_code, 302)

    def test_website_flashes_outcome(self):
        tag = make_tag(self.a, self.alice)
        self.a.post(f"/u/{self.alice}/tag/{tag}/invite", data={"friend_username": self.bob})
        page = self.a.get(f"/u/{self.alice}/tag_list").get_data(as_text=True)
        self.assertIn("You can only invite your friends", page)

    def test_list(self):
        empty = make_tag(self.a, self.alice, "Empty")
        tag = make_tag(self.a, self.alice)
        trip = make_trip(self.alice)
        self.a.post(f"/u/{self.alice}/attach_tag", json={"tag_id": tag, "trip_ids": [trip]})
        tags = {t["uid"]: t for t in tags_of(self.a, self.alice)["tags"]}
        self.assertEqual(tags[tag]["trip_ids"], [trip])
        self.assertEqual((tags[tag]["trip_count"], tags[tag]["length"], tags[tag]["duration"]),
                         (1, 400000, 7200))
        self.assertEqual((tags[empty]["trip_ids"], tags[empty]["length"]), ([], 0))
        self.assertIsNone(tags[empty]["latest_trip_end"])

    def test_update_and_delete(self):
        tag = make_tag(self.a, self.alice)
        change = {"name": "Summer", "colour": "#ffffff", "type": "collection"}
        # Not a 401 in the app, which would take the session for expired
        self.assertEqual(self.act(self.b, self.bob, f"update_tag/{tag}", **change).status_code, 403)
        self.assertEqual(self.act(self.b, self.bob, f"delete_tag/{tag}").status_code, 403)
        self.assertEqual(self.b.post(f"/u/{self.bob}/delete_tag/{tag}").status_code, 401)
        self.assertTrue(self.act(self.a, self.alice, f"update_tag/{tag}", **change).json["success"])
        self.assertEqual(tags_of(self.a, self.alice)["tags"][0]["name"], "Summer")
        self.assertTrue(self.act(self.a, self.alice, f"delete_tag/{tag}").json["success"])
        self.assertEqual(tags_of(self.a, self.alice)["tags"], [])

    def test_sharing(self):
        tag = make_tag(self.a, self.alice)
        invite = f"tag/{tag}/invite"
        refused = self.act(self.a, self.alice, invite, friend_username=self.bob)
        self.assertEqual((refused.status_code, refused.json["message"]), (400, "tagInviteNotFriend"))
        befriend(self.alice, self.bob)
        self.assertEqual(tags_of(self.a, self.alice)["friends"], [self.bob])
        sent = self.act(self.a, self.alice, invite, friend_username=self.bob)
        self.assertEqual((sent.status_code, sent.json["message"]), (200, "tagInviteSent"))
        again = self.act(self.a, self.alice, invite, friend_username=self.bob)
        self.assertEqual((again.status_code, again.json["message"]), (200, "tagInviteExists"))

        # Pending: seen as an invitation, not yet as a tag
        seen = tags_of(self.b, self.bob)
        self.assertEqual(([i["tag_id"] for i in seen["invitations"]], seen["tags"]), ([tag], []))
        accepted = self.act(self.b, self.bob, f"tag/{tag}/respond", action="accept")
        self.assertEqual(accepted.json["message"], "tagInviteAccepted")
        seen = tags_of(self.b, self.bob)
        self.assertEqual(seen["invitations"], [])
        self.assertEqual((seen["tags"][0]["is_owner"], seen["tags"][0]["owner"]), (False, self.alice))
        self.assertEqual(seen["tags"][0]["members"], [{"username": self.bob, "status": "accepted"}])

        twice = self.act(self.b, self.bob, f"tag/{tag}/respond", action="accept")
        self.assertEqual((twice.status_code, twice.json["message"]), (400, "tagInviteNotFound"))

        # Leaving takes the member's trips along
        trip = make_trip(self.bob)
        self.b.post(f"/u/{self.bob}/attach_tag", json={"tag_id": tag, "trip_ids": [trip]})
        self.assertEqual(tags_of(self.a, self.alice)["tags"][0]["trip_ids"], [trip])
        self.assertEqual(self.act(self.b, self.bob, f"tag/{tag}/leave").json["message"], "tagLeft")
        self.assertEqual(tags_of(self.a, self.alice)["tags"][0]["trip_ids"], [])


class Tickets(unittest.TestCase):
    def setUp(self):
        self.user = make_user()
        self.client = login(self.user)

    def attach(self, trips, tickets):
        response = self.client.get(f"/u/{self.user}/attachSelected", query_string={
            "trips": ",".join(map(str, trips)), "ticket_ids": ",".join(map(str, tickets)),
        })
        self.assertEqual(response.status_code, 200)

    def test_page_still_renders(self):
        make_ticket(self.client, self.user)
        self.assertIn(b"<html", self.client.get(f"/u/{self.user}/ticket_list").data)

    def test_empty(self):
        data = tickets_of(self.client, self.user)
        self.assertEqual((data["tickets"], data["groups"], data["trips"]), ([], [], {}))

    def test_shares_groups_and_order(self):
        today = date.today()
        old = make_ticket(self.client, self.user, price=50, valid_from="2025-01-01", valid_until="2025-01-31")
        new = make_ticket(
            self.client, self.user, valid_from=str(today - timedelta(days=1)),
            valid_until=str(today + timedelta(days=1)),
        )
        card = make_ticket(self.client, self.user, name="Card", price=100, uses=10)
        one, two = make_trip(self.user), make_trip(self.user)
        # The card first: it is trip one's main ticket, though the newer one
        self.attach([one], [card, new])
        self.attach([two], [new])
        data = tickets_of(self.client, self.user)
        self.assertEqual(data["trips"], {
            str(one): [{"ticket_id": card, "share": 10}, {"ticket_id": new, "share": 30}],
            str(two): [{"ticket_id": new, "share": 30}],
        })
        tickets = {t["uid"]: t for t in data["tickets"]}
        self.assertEqual([tickets[i]["state"] for i in (old, new, card)], ["expired", "valid", "active"])
        self.assertEqual((tickets[card]["used"], tickets[card]["elapsed"]), (1, 10))
        self.assertEqual({tuple(sorted(g["ticket_ids"])) for g in data["groups"]}, {(old, new), (card,)})

    def test_shares_match_the_trip_pages(self):
        # The app's shares are computed in bulk: the same as those shown trip by trip
        from src.tickets import ticket_trip_share

        card = make_ticket(self.client, self.user, price=90, uses=3, use_minutes=60)
        trips = [make_trip(self.user), make_trip(self.user)]
        self.attach(trips, [card])
        data = tickets_of(self.client, self.user)
        with app.test_request_context():
            for trip in trips:
                self.assertEqual(data["trips"][str(trip)][0]["share"], ticket_trip_share(card, trip))

    def test_other_users_refused(self):
        other = login(make_user())
        self.assertEqual(other.get(f"/u/{self.user}/ticket_list?fromApp=true").status_code, 401)
        self.assertEqual(other.get(f"/u/{self.user}/tag_list?fromApp=true").status_code, 401)


class NewTrip(unittest.TestCase):
    def test_saved_with_own_tags_and_tickets_only(self):
        user, other = make_user(), make_user()
        client, stranger = login(user), login(other)
        tag, ticket = make_tag(client, user), make_ticket(client, user)
        second = make_ticket(client, user)
        response = client.post(f"/u/{user}/saveTrip", data={
            "fromApp": "true",
            "jsonPath": json.dumps([{"lat": 48.84, "lng": 2.37}, {"lat": 45.76, "lng": 4.86}]),
            "newTrip": json.dumps({
                "originStation": [[48.84, 2.37], "🇫🇷 Paris"],
                "destinationStation": [[45.76, 4.86], "🇫🇷 Lyon"],
                "type": "train", "operator": "SNCF", "lineName": "", "material_type": "", "reg": "",
                "seat": "", "notes": "", "price": "", "currency": "", "purchasing_date": "",
                "precision": "onlyDate", "onlyDate": "2025-05-01", "onlyDateDuration": "",
                "trip_length": 400000, "estimated_trip_duration": 7200, "waypoints": "[]",
                "visibility": "private",
                "tag_ids": [tag, make_tag(stranger, other)],
                "ticket_ids": [second, make_ticket(stranger, other), ticket],
            }),
        })
        self.assertEqual(response.status_code, 200)
        trip = response.json["newTrip"]["trip_id"]
        self.assertEqual(trip_tickets(trip), [second, ticket])
        self.assertEqual(tags_of(client, user)["tags"][0]["trip_ids"], [trip])
        self.assertEqual(tags_of(stranger, other)["tags"][0]["trip_ids"], [])


class TripPatch(unittest.TestCase):
    def setUp(self):
        self.user, self.other = make_user(), make_user()
        self.client, self.stranger = login(self.user), login(self.other)
        self.trip = make_trip(self.user)

    def patch(self, **fields):
        return self.client.post(f"/u/{self.user}/patchTrip", json={"trip_id": self.trip, **fields})

    def tags(self, trip):
        return {t["uid"] for t in tags_of(self.client, self.user)["tags"] if trip in t["trip_ids"]}

    def test_tags_replaced_cleared_or_left(self):
        one, two = make_tag(self.client, self.user, "1"), make_tag(self.client, self.user, "2")
        self.assertIn("tag_ids", self.patch(tag_ids=[one]).json["patched"])
        self.assertEqual(self.tags(self.trip), {one})
        self.patch(tag_ids=[two])
        self.assertEqual(self.tags(self.trip), {two})
        self.patch(notes="x")
        self.assertEqual(self.tags(self.trip), {two})
        self.patch(tag_ids=None)
        self.assertEqual(self.tags(self.trip), set())

    def test_copy_gets_the_tags(self):
        tag = make_tag(self.client, self.user)
        copy = self.patch(tag_ids=[tag], copy=True).json["trip_id"]
        self.assertEqual((self.tags(copy), self.tags(self.trip)), ({tag}, set()))

    def test_tags_left_as_they_were_when_the_trip_is_not_saved(self):
        one, two = make_tag(self.client, self.user, "1"), make_tag(self.client, self.user, "2")
        self.patch(tag_ids=[one])
        with mock.patch.object(trainlog, "update_trip", side_effect=RuntimeError("db down")):
            self.assertEqual(self.patch(tag_ids=[two], notes="x").status_code, 500)
        self.assertEqual(self.tags(self.trip), {one})

    def test_no_copy_left_when_its_tags_are_not_saved(self):
        tag = make_tag(self.client, self.user)
        count = "SELECT COUNT(*) FROM trips WHERE user_id = :u"
        with app.app_context():
            user_id = trainlog.get_user_id(self.user)
            with pg_session() as pg:
                before = pg.execute(count, {"u": user_id}).scalar()
        with mock.patch.object(trainlog, "set_trip_tags", side_effect=RuntimeError("db down")):
            self.assertEqual(self.patch(tag_ids=[tag], copy=True).status_code, 500)
        with app.app_context(), pg_session() as pg:
            self.assertEqual(pg.execute(count, {"u": user_id}).scalar(), before)

    def test_ticket_order_kept(self):
        first, second = make_ticket(self.client, self.user), make_ticket(self.client, self.user)
        self.assertEqual(self.patch(ticket_ids=[second, first]).status_code, 200)
        self.assertEqual(trip_tickets(self.trip), [second, first])
        self.patch(notes="x")
        self.assertEqual(trip_tickets(self.trip), [second, first])

    def test_someone_elses_refused(self):
        tag, ticket = make_tag(self.stranger, self.other), make_ticket(self.stranger, self.other)
        for fields in ({"tag_ids": [tag]}, {"ticket_ids": [ticket]}):
            with self.subTest(fields=fields):
                self.assertEqual(self.patch(notes="changed", **fields).status_code, 400)
        self.assertEqual(trip_tickets(self.trip), [])
        with app.app_context(), pg_session() as pg:
            notes = pg.execute("SELECT notes FROM trips WHERE trip_id = :t", {"t": self.trip}).scalar()
        self.assertNotEqual(notes, "changed")


if __name__ == "__main__":
    unittest.main()
