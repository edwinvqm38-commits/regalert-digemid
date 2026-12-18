import unittest
from unittest.mock import patch

from scripts import google_drive_auth as auth


class GoogleDriveAuthTest(unittest.TestCase):
    def test_con_oauth_de_usuario_se_prefiere_sobre_la_cuenta_de_servicio(self):
        env = {
            "GOOGLE_OAUTH_CLIENT_ID": "id",
            "GOOGLE_OAUTH_CLIENT_SECRET": "secreto",
            "GOOGLE_OAUTH_REFRESH_TOKEN": "refresh",
            "GOOGLE_SERVICE_ACCOUNT_JSON": "{}",
        }
        with patch.dict("os.environ", env, clear=True), patch.object(auth, "build") as build, patch.object(
            auth.Credentials, "refresh", return_value=None
        ):
            auth.get_drive_service()
        creds = build.call_args.kwargs["credentials"]
        self.assertEqual(creds.refresh_token, "refresh")
        self.assertEqual(creds.client_id, "id")

    def test_oauth_incompleto_cae_a_cuenta_de_servicio(self):
        env = {"GOOGLE_OAUTH_CLIENT_ID": "id", "GOOGLE_SERVICE_ACCOUNT_JSON": "{}"}
        with patch.dict("os.environ", env, clear=True), patch.object(
            auth.service_account.Credentials, "from_service_account_info", return_value="sa"
        ), patch.object(auth, "build") as build:
            auth.get_drive_service()
        self.assertEqual(build.call_args.kwargs["credentials"], "sa")

    def test_secretos_antiguos_json_se_aceptan(self):
        env = {
            "GOOGLE_OAUTH_CLIENT_JSON": '{"installed": {"client_id": "id2", "client_secret": "s2"}}',
            "GOOGLE_OAUTH_TOKEN_JSON": '{"refresh_token": "r2"}',
        }
        with patch.dict("os.environ", env, clear=True), patch.object(auth, "build") as build, patch.object(
            auth.Credentials, "refresh", return_value=None
        ):
            auth.get_drive_service()
        creds = build.call_args.kwargs["credentials"]
        self.assertEqual((creds.client_id, creds.refresh_token), ("id2", "r2"))

    def test_token_vencido_cae_a_cuenta_de_servicio(self):
        env = {
            "GOOGLE_OAUTH_CLIENT_ID": "id", "GOOGLE_OAUTH_CLIENT_SECRET": "s", "GOOGLE_OAUTH_REFRESH_TOKEN": "r",
            "GOOGLE_SERVICE_ACCOUNT_JSON": "{}",
        }
        with patch.dict("os.environ", env, clear=True), patch.object(
            auth.Credentials, "refresh", side_effect=auth.RefreshError("invalid_grant")
        ), patch.object(auth.service_account.Credentials, "from_service_account_info", return_value="sa"), patch.object(
            auth, "build"
        ) as build:
            auth.get_drive_service()
        self.assertEqual(build.call_args.kwargs["credentials"], "sa")

    def test_sin_credenciales_falla_con_mensaje(self):
        with patch.dict("os.environ", {}, clear=True), self.assertRaises(ValueError):
            auth.get_drive_service()


if __name__ == "__main__":
    unittest.main()
