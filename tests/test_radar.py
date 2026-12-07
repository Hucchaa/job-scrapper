import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock

import radar


class TestRadar(unittest.TestCase):
    def setUp(self):
        self.profile = {
            "skills": ["Python", "SQL", "FastAPI", "Docker"],
            "roles": ["python developer", "software engineer", "data analyst"],
            "max_years": 3,
            "min_score": 60,
        }

    def test_word_and_token_boundaries(self):
        self.assertFalse(radar.has("JavaScript developer", "Java"))
        self.assertTrue(radar.has("Experience with C++20 and C#", "C++"))
        self.assertTrue(radar.has("Experience with C++20 and C#", "C#"))
        # Lowercase prose "go" must NOT match the Go programming language
        self.assertFalse(radar.has("Ready to go beyond expectations", "Go"))
        self.assertTrue(radar.has("Backend services in Go and Python", "Go"))

    def test_evaluate_match_and_internship(self):
        job = {
            "title": "Software Engineer Intern",
            "location": "Bengaluru, India",
            "description": "<p>Requires Python, SQL, and 0-2 years of experience.</p>",
        }
        res = radar.evaluate(job, self.profile)
        self.assertIsNotNone(res)
        self.assertEqual(res["score"], 100)
        self.assertEqual(res["employment"], "Internship")
        self.assertIn("0+ years", res["experience"])

    def test_evaluate_ignores_company_age_and_rejects_senior(self):
        job = {
            "title": "Python Developer",
            "location": "Hyderabad, India",
            "description": "25 years in business. Requires Python, SQL, 1-3 years experience.",
        }
        res = radar.evaluate(job, self.profile)
        self.assertIsNotNone(res)
        self.assertEqual(res["score"], 100)

        senior = {"title": "Sr. Python Developer", "location": "India", "description": "Python"}
        self.assertIsNone(radar.evaluate(senior, self.profile))

    def test_safe_url(self):
        self.assertTrue(radar.safe_url("https://boards.greenhouse.io/stripe/jobs/1"))
        self.assertFalse(radar.safe_url("javascript:alert(1)"))
        self.assertFalse(radar.safe_url("http://insecure.example.com"))

    def test_scrape_handles_null_fields(self):
        mock_client = MagicMock()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "jobs": [
                {
                    "id": 42,
                    "title": "Python Developer",
                    "absolute_url": "https://boards.greenhouse.io/acme/jobs/42",
                    "location": None,
                    "content": None,
                    "updated_at": "2026-12-01T00:00:00Z",
                }
            ]
        }
        mock_client.request.return_value = mock_resp
        rows = radar.scrape("greenhouse", "acme", client=mock_client)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["location"], "")
        self.assertEqual(rows[0]["description"], "")
        self.assertEqual(rows[0]["posted"], "2026-12-01T00:00:00Z")

    def test_sqlite_upsert_preserves_status_and_enforces_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.db"
            conn = radar.init_db(db_path)
            jid = radar.make_job_id("Greenhouse", "Stripe", "123")
            self.assertEqual(jid, radar.make_job_id("greenhouse", "stripe", "123"))

            rec = {
                "id": jid,
                "company": "Stripe",
                "title": "Software Engineer",
                "url": "https://stripe.com/jobs/123",
                "location": "Bengaluru, India",
                "posted": "2026-12-01",
                "experience": "1+ years (verify)",
                "skills": "Python",
                "missing": "",
                "score": 100,
                "eligibility": "Review",
                "description": "Python",
                "first_seen": "2026-12-01T00:00:00+00:00",
                "last_seen": "2026-12-01T00:00:00+00:00",
                "employment": "Full-time",
                "salary": "Not disclosed",
            }
            radar.upsert_jobs(conn, [rec])
            conn.execute("UPDATE jobs SET status = 'Applied' WHERE id = ?", (jid,))
            conn.commit()

            # Re-upsert should preserve status='Applied' and original first_seen
            rec["last_seen"] = "2026-12-02T00:00:00+00:00"
            rec["first_seen"] = "2026-12-02T00:00:00+00:00"
            radar.upsert_jobs(conn, [rec])

            row = conn.execute("SELECT status, first_seen, last_seen FROM jobs WHERE id = ?", (jid,)).fetchone()
            self.assertEqual(row["status"], "Applied")
            self.assertEqual(row["first_seen"], "2026-12-01T00:00:00+00:00")
            self.assertEqual(row["last_seen"], "2026-12-02T00:00:00+00:00")

            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE jobs SET status = 'HackedStatus' WHERE id = ?", (jid,))
            conn.close()

    def test_web_jsonld_extraction(self):
        mock_client = MagicMock()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = (
            '<html><head><script type="application/ld+json">'
            '{"@type":"JobPosting","title":"Python Developer","url":"/jobs/99",'
            '"datePosted":"2026-12-01","description":"Python and SQL",'
            '"jobLocation":{"address":{"addressLocality":"Bengaluru","addressCountry":"India"}}}'
            '</script></head></html>'
        )
        mock_client.request.return_value = mock_resp
        rows = radar.scrape("web", "https://careers.example.com", client=mock_client)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["title"], "Python Developer")
        self.assertEqual(rows[0]["url"], "https://careers.example.com/jobs/99")
        self.assertIn("Bengaluru", rows[0]["location"])

    def test_sitemap_url_extraction(self):
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            '<url><loc>https://example.com/about</loc></url>'
            '<url><loc>https://example.com/jobs/python-dev</loc></url>'
            '<url><loc>http://insecure.example.com/jobs/1</loc></url>'
            '</urlset>'
        )
        urls = radar._extract_sitemap_urls(xml)
        self.assertEqual(urls, ["https://example.com/jobs/python-dev"])


if __name__ == "__main__":
    unittest.main()
