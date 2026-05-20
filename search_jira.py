import urllib.request
import json

url = "https://issues.apache.org/jira/rest/api/2/search?jql=text~%22ExceptionInChainedOperatorException%22&maxResults=5"
try:
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req) as response:
        data = json.loads(response.read().decode())
        with open("/app/jira.txt", "w") as f:
            for issue in data.get("issues", []):
                f.write(f"{issue['key']} {issue['fields']['summary']}\n")
except Exception as e:
    with open("/app/jira.txt", "w") as f:
        f.write(str(e))
