"""Friends, on the website and as the mobile app reads and changes them (fromApp=true)."""

import unittest

from tests.harness import are_friends, befriend, login, make_trip, make_user, uid


class FriendsApp(unittest.TestCase):
    def setUp(self):
        self.alice, self.bob = make_user(), make_user(friend_search=True)
        self.a, self.b = login(self.alice), login(self.bob)

    def act(self, client, user, action, other, app=True):
        query = "?fromApp=true" if app else ""
        return client.post(f"/u/{user}/{action}/{uid(other)}{query}")

    def friends(self, client, user):
        return client.get(f"/u/{user}/friends?fromApp=true").json

    def names(self, client, user):
        return {k: [f["username"] for f in v] for k, v in self.friends(client, user).items()}

    def test_website_still_gets_pages(self):
        self.assertIn(b"<html", self.a.get(f"/u/{self.alice}/friends").data)
        for client, user, action, other, text in (
            (self.a, self.alice, "requestFriend", self.bob, "Friend request sent!"),
            (self.b, self.bob, "acceptFriendship", self.alice, "has been accepted!"),
            (self.a, self.alice, "cancelFriendship", self.bob, None),
            (self.a, self.alice, "cancelFriendship", self.bob, "No friendship"),
            (self.a, self.alice, "requestFriend", self.alice, "to yourself"),
        ):
            with self.subTest(action=action, text=text):
                response = self.act(client, user, action, other, app=False)
                self.assertEqual(response.status_code, 302)
                self.assertTrue(response.location.endswith(f"/u/{user}/friends"))
                page = client.get(f"/u/{user}/friends").get_data(as_text=True)
                self.assertIn(text or "alert-success", page)

    def test_request_accept_remove(self):
        sent = self.act(self.a, self.alice, "requestFriend", self.bob)
        self.assertEqual((sent.status_code, sent.json["message"]), (200, "friendRequestSent"))
        again = self.act(self.a, self.alice, "requestFriend", self.bob)
        self.assertEqual((again.status_code, again.json["message"]), (200, "friendRequestPending"))
        self.assertEqual(
            self.names(self.a, self.alice), {"friends": [], "incoming": [], "outgoing": [self.bob]}
        )
        self.assertEqual(
            self.names(self.b, self.bob), {"friends": [], "incoming": [self.alice], "outgoing": []}
        )
        accepted = self.act(self.b, self.bob, "acceptFriendship", self.alice)
        self.assertEqual(accepted.json["message"], "friendFriendshipAccepted")
        self.assertTrue(are_friends(self.alice, self.bob))
        removed = self.act(self.a, self.alice, "cancelFriendship", self.bob)
        self.assertEqual(
            (removed.status_code, removed.json["message"]), (200, "friendFriendshipCanceled")
        )
        self.assertFalse(are_friends(self.alice, self.bob))

    def test_decline(self):
        self.act(self.a, self.alice, "requestFriend", self.bob)
        declined = self.act(self.b, self.bob, "cancelFriendship", self.alice)
        self.assertEqual(declined.json["message"], "friendRequestCanceled")
        self.assertEqual(
            self.names(self.a, self.alice), {"friends": [], "incoming": [], "outgoing": []}
        )

    def test_refusals(self):
        hidden = make_user(friend_search=False)
        for action, other, message in (
            ("requestFriend", hidden, "friendNotAuthorized"),
            ("requestFriend", self.alice, "friendRequestToSelf"),
            ("acceptFriendship", self.bob, "friendNoFriendshipFound"),
            ("cancelFriendship", self.bob, "friendNoFriendshipFound"),
        ):
            with self.subTest(message=message):
                refused = self.act(self.a, self.alice, action, other)
                self.assertEqual((refused.status_code, refused.json["message"]), (400, message))

    def test_what_a_friend_shows(self):
        befriend(self.alice, self.bob)
        make_trip(self.bob, visibility="friends")
        make_trip(self.bob, visibility="private")
        friend = self.friends(self.a, self.alice)["friends"][0]
        self.assertEqual((friend["uid"], friend["trips"], friend["km"]), (uid(self.bob), 1, 400))
        self.assertFalse(friend["traveling"])
        self.assertRegex(friend["since"], r"^\d{4}-\d\d-\d\d$")
