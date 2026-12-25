Atlas-CASP/1 - CSE361 Project 1, Phase 1

Requirements: Python 3.10 or later. No third-party Python packages required.

From this folder:
  python -m unittest discover -s tests -v
  python run_experiments.py --scenario baseline --runs 5
  python analyze_results.py results

Server and four clients in separate terminals:
  python server.py --port 9000 --duration 30
  python peer.py --id 1 --port 9101 --duration 30
  python peer.py --id 2 --port 9102 --duration 30
  python peer.py --id 3 --port 9103 --duration 30
  python peer.py --id 4 --port 9104 --duration 30

Start the server first. All protocol traffic uses UDP.
JOIN/PEERS perform initialization; CHUNK_REQ/CHUNK_DATA exchange map tiles.
See README.md for detailed instructions and MINI_RFC.md for the protocol draft.
See PROJECT_PROPOSAL.md for the proposal draft; review before submission.
Fresh independent-process Phase 1 evidence is in results-phase1/.

Five-minute demo video link:https://drive.google.com/file/d/1lFrKyjLUrFXVcwK8rGVCeBgiRXq6b3YJ/view?usp=sharing
PENDING - replace with the team's actual uploaded video link.
Set access to "anyone with the link can view" and verify access before submission.
This missing link means the Phase 1 submission is not yet complete.
