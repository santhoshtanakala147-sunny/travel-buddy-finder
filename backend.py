from flask import Flask, request, jsonify, Response, stream_with_context, send_from_directory
from flask_cors import CORS
from datetime import datetime
import sqlite3
import os
import random
import json
import queue
import threading
import time

App = Flask(__name__)
CORS(App)

DB_FILE = 'travel_buddy.db'

# ── Live updates (Server-Sent Events) ─────────────────────────────
# Every connected browser tab registers a Queue here. broadcast() pushes
# an event onto every subscriber's queue; each client's /api/stream
# generator blocks on its own queue and yields events as they arrive.
_subscribers = []
_subscribers_lock = threading.Lock()


def broadcast(event_type, data):
    payload = json.dumps({'type': event_type, 'data': data})
    with _subscribers_lock:
        dead = []
        for q in _subscribers:
            try:
                q.put_nowait(payload)
            except queue.Full:
                dead.append(q)
        for q in dead:
            _subscribers.remove(q)


def current_stats():
    return {
        'totalUsers': len(array_users),
        'pendingRequests': request_queue.get_size(),
        'totalRoutes': len(location_graph.get_all()),
        'matchesMade': match_count,
    }



array_users = []
users_counter = 1



class ListNode:
    def __init__(self, data):
        self.data = data
        self.next = None

class LinkedList:
    def __init__(self):
        self.head = None

    def append(self, data):
        node = ListNode(data)
        if not self.head:
            self.head = node
        else:
            curr = self.head
            while curr.next:
                curr = curr.next
            curr.next = node        

    def find_by_destination(self, dest):
        results = []
        curr = self.head
        while curr:
            if dest.lower() in curr.data.get('destination', '').lower():
                results.append(curr.data)
            curr = curr.next         
        return results

    def find_by_style(self, style):
        results = []
        curr = self.head
        while curr:
            if curr.data.get('travelStyle', '') == style:
                results.append(curr.data)
            curr = curr.next
        return results

    def to_list(self):
        result = []
        curr = self.head
        while curr:
            result.append(curr.data)
            curr = curr.next
        return result

list_travelers = LinkedList()


class Graph:
    def __init__(self):
        self.adj = {}

    def add_vertex(self, city):
        if city not in self.adj:
            self.adj[city] = []

    def add_edge(self, city1, city2):
        self.add_vertex(city1)
        self.add_vertex(city2)
        if city2 not in self.adj[city1]:
            self.adj[city1].append(city2)
        if city1 not in self.adj[city2]:
            self.adj[city2].append(city1)

    def get_neighbors(self, city):
        return self.adj.get(city, [])

    def bfs(self, start):
        if start not in self.adj:
            return []
        visited = {start}
        queue   = [start]
        result  = []
        while queue:
            city = queue.pop(0)
            result.append(city)
            for neighbor in self.adj[city]:
                if neighbor not in visited:
                    visited.add(neighbor)
                    queue.append(neighbor)
        return result                 # Fixed: return is outside the while loop

    def get_all(self):
        return self.adj


location_graph = Graph()
DEFAULT_ROUTES = [
    ('Tokyo',     'Seoul'),
    ('Seoul',     'Beijing'),
    ('Bangkok',   'Tokyo'),
    ('Bangkok',   'Bali'),
    ('Bangkok',   'Singapore'),
    ('Bali',      'Sydney'),
    ('Sydney',    'Singapore'),
    ('Singapore', 'Mumbai'),
    ('Paris',     'London'),
    ('Paris',     'Rome'),
    ('Paris',     'Amsterdam'),
    ('London',    'Amsterdam'),
    ('London',    'NYC'),
    ('Rome',      'Cairo'),
    ('Cairo',     'Dubai'),
    ('Dubai',     'Mumbai'),
    ('NYC',       'Toronto'),
]
for a, b in DEFAULT_ROUTES:
    location_graph.add_edge(a, b)



class Queue:
    def __init__(self):
        self.data = []

    def is_empty(self):
        return len(self.data) == 0

    def enqueue(self, item):
        self.data.append(item)        

    def dequeue(self):
        if self.is_empty():
            return None
        return self.data.pop(0)      

    def peek(self):
        return self.data[0] if self.data else None

    def get_size(self):
        return len(self.data)

    def to_list(self):
        return list(self.data)

request_queue = Queue()
match_count   = 0



class Stack:
    def __init__(self):
        self.data = []

    def is_empty(self):
        return len(self.data) == 0

    def push(self, item):
        self.data.append(item)

    def pop(self):
        if self.is_empty():
            return None
        return self.data.pop()       

    def peek(self):
        return self.data[-1] if self.data else None

    def size(self):
        return len(self.data)

    def to_list(self):
        return list(self.data)

undo_stack = Stack()



def get_db():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_db()
    c = conn.cursor()
    c.executescript('''
        CREATE TABLE IF NOT EXISTS users (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            name        TEXT NOT NULL,
            email       TEXT UNIQUE NOT NULL,
            phone       TEXT,
            age         TEXT,
            gender      TEXT,
            destination TEXT NOT NULL,
            travelStyle TEXT,
            travelDate  TEXT,
            endDate     TEXT,
            ecName      TEXT,
            ecPhone     TEXT,
            photo       TEXT,
            created_at  TEXT
        );

        CREATE TABLE IF NOT EXISTS requests (
            id          INTEGER PRIMARY KEY,
            from_user   TEXT NOT NULL,
            to_user     TEXT NOT NULL,
            destination TEXT NOT NULL,
            status      TEXT DEFAULT 'pending',
            created_at  TEXT
        );

        CREATE TABLE IF NOT EXISTS matches (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            from_user   TEXT,
            to_user     TEXT,
            destination TEXT,
            matched_at  TEXT
        );

        CREATE TABLE IF NOT EXISTS undo_log (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id  INTEGER,
            from_user   TEXT,
            to_user     TEXT,
            destination TEXT,
            undone_at   TEXT
        );

        CREATE TABLE IF NOT EXISTS reports (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            reporter    TEXT,
            reported    TEXT,
            reason      TEXT,
            created_at  TEXT
        );

        CREATE TABLE IF NOT EXISTS graph_edges (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            city1       TEXT NOT NULL,
            city2       TEXT NOT NULL,
            UNIQUE(city1, city2)
        );

        CREATE TABLE IF NOT EXISTS messages (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            sender      TEXT NOT NULL,
            recipient   TEXT NOT NULL,
            body        TEXT NOT NULL,
            created_at  TEXT
        );
    ''')
    conn.commit()
    conn.close()

def load_db_into_memory():
    """Load existing DB rows back into in-memory structures on startup."""
    global users_counter, match_count
    conn = get_db()
    c = conn.cursor()

    # Reload users into Array + Linked List
    for row in c.execute("SELECT * FROM users ORDER BY id"):
        user = dict(row)
        array_users.append(user)
        list_travelers.append(user)
        if user['id'] >= users_counter:
            users_counter = user['id'] + 1

    # Reload pending queue requests (normalize column names to 'from'/'to')
    for row in c.execute("SELECT * FROM requests WHERE status='pending' ORDER BY id"):
        req = dict(row)
        req['from'] = req.get('from_user', '')
        req['to'] = req.get('to_user', '')
        request_queue.enqueue(req)
        undo_stack.push(req)

    # Reload match count
    row = c.execute("SELECT COUNT(*) as cnt FROM matches").fetchone()
    match_count = row['cnt'] if row else 0

    # Reload any custom routes added via /api/graph/edge
    for row in c.execute("SELECT city1, city2 FROM graph_edges"):
        location_graph.add_edge(row['city1'], row['city2'])

    conn.close()


SEED_USERS = [
    { 'name':'Arjun Mehta',  'email':'arjun@mail.com',  'phone':'+91 9876543210', 'age':'26', 'gender':'Male',   'destination':'Tokyo',  'travelStyle':'Adventure',    'travelDate':'2026-07-10', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
    { 'name':'Priya Sharma', 'email':'priya@mail.com',  'phone':'+91 9123456789', 'age':'24', 'gender':'Female', 'destination':'Paris',  'travelStyle':'Cultural',     'travelDate':'2026-08-05', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
    { 'name':'Rahul Nair',   'email':'rahul@mail.com',  'phone':'+91 9988776655', 'age':'29', 'gender':'Male',   'destination':'Bali',   'travelStyle':'Budget',       'travelDate':'2026-09-01', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
    { 'name':'Sneha Iyer',   'email':'sneha@mail.com',  'phone':'+91 9871234560', 'age':'23', 'gender':'Female', 'destination':'Tokyo',  'travelStyle':'Cultural',     'travelDate':'2026-07-15', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
    { 'name':'Vikram Das',   'email':'vikram@mail.com', 'phone':'+91 9000011111', 'age':'31', 'gender':'Male',   'destination':'London', 'travelStyle':'Luxury',       'travelDate':'2026-06-20', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
    { 'name':'Meera Pillai', 'email':'meera@mail.com',  'phone':'+91 9222233333', 'age':'27', 'gender':'Female', 'destination':'Bali',   'travelStyle':'Adventure',    'travelDate':'2026-09-15', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
    { 'name':'Aditya Kumar', 'email':'adi@mail.com',    'phone':'+91 9444455555', 'age':'25', 'gender':'Male',   'destination':'Paris',  'travelStyle':'Budget',       'travelDate':'2026-08-20', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
    { 'name':'Divya Menon',  'email':'divya@mail.com',  'phone':'+91 9666677777', 'age':'22', 'gender':'Female', 'destination':'Dubai',  'travelStyle':'Luxury',       'travelDate':'2026-07-25', 'endDate':'', 'ecName':'', 'ecPhone':'', 'photo':'' },
]

def seed_if_empty():
    global users_counter
    conn = get_db()
    c = conn.cursor()
    count = c.execute("SELECT COUNT(*) FROM users").fetchone()[0]
    if count == 0:
        for u in SEED_USERS:
            c.execute('''
                INSERT OR IGNORE INTO users
                (name,email,phone,age,gender,destination,travelStyle,travelDate,endDate,ecName,ecPhone,photo,created_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            ''', (u['name'], u['email'], u['phone'], u['age'], u['gender'],
                  u['destination'], u['travelStyle'], u['travelDate'],
                  u['endDate'], u['ecName'], u['ecPhone'], u['photo'],
                  datetime.now().isoformat()))
        conn.commit()
    conn.close()



def user_to_dict(row):
    if isinstance(row, sqlite3.Row):
        return dict(row)
    return row


PRIVATE_USER_FIELDS = {'photo', 'email', 'phone', 'ecName', 'ecPhone'}


def sanitize_user_public(user):
    """Strip sensitive PII before returning traveler profiles to other users."""
    safe = {k: v for k, v in user.items() if k not in PRIVATE_USER_FIELDS}
    safe['hasPhoto'] = bool(user.get('photo'))
    return safe


@App.route('/', methods=['GET'])
def index():
    return send_from_directory(os.path.dirname(os.path.abspath(__file__)), 'travel_buddy_finder.html')



@App.route('/api/health', methods=['GET'])
def health():
    return jsonify({'status': 'ok', 'message': 'Travel Buddy Finder API running'})



@App.route('/api/users', methods=['POST'])
def register_user():
    global users_counter
    data = request.get_json() or {}

    name        = data.get('name', '').strip()
    email       = data.get('email', '').strip()
    destination = data.get('destination', '').strip()

    
    if not name or not email or not destination:
        return jsonify({'error': 'Name, email and destination are required.'}), 400

    
    if any(u.get('email') == email for u in array_users):
        return jsonify({'error': 'A profile with this email already exists.'}), 409

    user = {
        'id':          users_counter,
        'name':        name,
        'email':       email,
        'phone':       data.get('phone', '').strip(),
        'age':         data.get('age', ''),
        'gender':      data.get('gender', ''),
        'destination': destination,
        'travelStyle': data.get('travelStyle', ''),
        'travelDate':  data.get('travelDate', ''),
        'endDate':     data.get('endDate', ''),
        'ecName':      data.get('ecName', '').strip(),
        'ecPhone':     data.get('ecPhone', '').strip(),
        'photo':       data.get('photo', ''),       
        'created_at':  datetime.now().isoformat()
    }

    
    array_users.append(user)
    users_counter += 1

    
    list_travelers.append(user)

   
    city = destination.split(',')[0].strip()
    location_graph.add_vertex(city)

    conn = get_db()
    try:
        conn.execute('''
            INSERT INTO users
            (name,email,phone,age,gender,destination,travelStyle,travelDate,endDate,ecName,ecPhone,photo,created_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
        ''', (user['name'], user['email'], user['phone'], user['age'], user['gender'],
              user['destination'], user['travelStyle'], user['travelDate'],
              user['endDate'], user['ecName'], user['ecPhone'], user['photo'],
              user['created_at']))
        conn.commit()
    finally:
        conn.close()

    broadcast('new_user', {'name': name, 'destination': destination, 'stats': current_stats()})

    return jsonify({'message': f'Profile registered successfully! Welcome, {name}.', 'user': user}), 201



def _parse_date(s):
    if not s:
        return None
    try:
        return datetime.strptime(s, '%Y-%m-%d')
    except (ValueError, TypeError):
        return None


def compute_compatibility(user_a, user_b):
    """Score two travelers 0-100 on how good a match they are.
    Combines: destination proximity (Graph/BFS), travel style, date overlap, age.
    """
    if user_a.get('id') == user_b.get('id'):
        return None

    score = 0
    breakdown = {}

    # Destination (0-40): exact match beats "reachable via graph"
    dest_a = (user_a.get('destination') or '').split(',')[0].strip().lower()
    dest_b = (user_b.get('destination') or '').split(',')[0].strip().lower()
    if dest_a and dest_a == dest_b:
        score += 40
        breakdown['destination'] = 40
    elif dest_a and dest_b:
        matched_city = next((k for k in location_graph.get_all() if k.lower() == dest_a), None)
        reachable = {c.lower() for c in location_graph.bfs(matched_city)} if matched_city else set()
        if dest_b in reachable:
            score += 18
            breakdown['destination'] = 18
        else:
            breakdown['destination'] = 0
    else:
        breakdown['destination'] = 0

    # Travel style (0-25)
    style_a = user_a.get('travelStyle') or ''
    style_b = user_b.get('travelStyle') or ''
    if style_a and style_a == style_b:
        score += 25
        breakdown['travelStyle'] = 25
    else:
        breakdown['travelStyle'] = 0

    # Date overlap (0-25)
    a_start, a_end = _parse_date(user_a.get('travelDate')), _parse_date(user_a.get('endDate'))
    b_start, b_end = _parse_date(user_b.get('travelDate')), _parse_date(user_b.get('endDate'))
    date_pts = 0
    if a_start and b_start:
        a_end_eff = a_end or a_start
        b_end_eff = b_end or b_start
        overlap = a_start <= b_end_eff and b_start <= a_end_eff
        if overlap:
            date_pts = 25
        else:
            gap_days = min(abs((a_start - b_start).days), abs((a_start - b_end_eff).days))
            if gap_days <= 14:
                date_pts = 12
    score += date_pts
    breakdown['dates'] = date_pts

    # Age proximity (0-10)
    age_pts = 0
    try:
        age_a, age_b = int(user_a.get('age')), int(user_b.get('age'))
        diff = abs(age_a - age_b)
        if diff <= 3:
            age_pts = 10
        elif diff <= 7:
            age_pts = 5
    except (TypeError, ValueError):
        pass
    score += age_pts
    breakdown['age'] = age_pts

    return {'score': min(100, score), 'breakdown': breakdown}


@App.route('/api/match/<int:uid>', methods=['GET'])
def get_matches(uid):
    user = next((u for u in array_users if u.get('id') == uid), None)
    if not user:
        return jsonify({'error': 'User not found.'}), 404

    limit = request.args.get('limit', default=10, type=int)
    matches = []
    for other in array_users:
        result = compute_compatibility(user, other)
        if result is None:
            continue
        matches.append({
            'user': sanitize_user_public(other),
            'score': result['score'],
            'breakdown': result['breakdown']
        })

    matches.sort(key=lambda m: m['score'], reverse=True)
    return jsonify({'baseUser': uid, 'matches': matches[:limit]})


@App.route('/api/users', methods=['GET'])
def get_users():
    dest  = request.args.get('destination', '').strip()
    style = request.args.get('style', '').strip()

    if dest:
        # Linked List traversal
        results = list_travelers.find_by_destination(dest)
    else:
        # Array — full list
        results = list(array_users)

    if style:
        results = [u for u in results if u.get('travelStyle') == style]

   
    safe = [sanitize_user_public(u) for u in results]
    return jsonify(safe)



@App.route('/api/users/<int:uid>', methods=['GET'])
def get_user(uid):
    user = next((u for u in array_users if u.get('id') == uid), None)
    if not user:
        return jsonify({'error': 'User not found.'}), 404
    return jsonify(sanitize_user_public(user))


@App.route('/api/login', methods=['POST'])
def login_user():
    data = request.get_json() or {}
    email = data.get('email', '').strip().lower()
    if not email:
        return jsonify({'error': 'Email is required.'}), 400
    user = next((u for u in array_users if (u.get('email') or '').strip().lower() == email), None)
    if not user:
        return jsonify({'error': 'No traveler profile found for that email.'}), 404
    return jsonify({'message': f"Welcome back, {user.get('name')}!", 'user': sanitize_user_public(user)})


@App.route('/api/graph/<city>', methods=['GET'])
def get_city(city):
    # Case-insensitive lookup
    matched = None
    for k in location_graph.get_all():
        if k.lower() == city.lower():
            matched = k
            break

    if not matched:
        return jsonify({'error': f'"{city}" is not in the travel graph.'}), 404

    neighbors   = location_graph.get_neighbors(matched)
    bfs_result  = location_graph.bfs(matched)
    # Exclude start city itself from reachable list (matches frontend bfsAll behaviour)
    reachable   = [c for c in bfs_result if c != matched]

    return jsonify({
        'city':        matched,
        'neighbors':   neighbors,
        'allReachable': reachable
    })


@App.route('/api/graph', methods=['GET'])
def get_graph():
    return jsonify(location_graph.get_all())


CITY_GUIDES = {
    'Tokyo': {
        'country': 'Japan', 'currency': 'JPY (¥)', 'language': 'Japanese',
        'bestTime': 'Mar–May (Cherry Blossoms) & Oct–Nov', 'dailyBudget': '$75–$160 / day',
        'emergency': '110 (Police) · 119 (Ambulance)',
        'transport': 'Get a Suica/Pasmo IC card for seamless JR & Tokyo Metro rides.',
        'safetyTip': 'Extremely safe even late at night; carry some cash for small ramen shops.',
        'places': [
            {'name': 'Senso-ji Temple', 'area': 'Asakusa', 'note': 'Tokyo\'s oldest Buddhist temple with lively Nakamise shopping street.'},
            {'name': 'Shibuya Crossing & Sky', 'area': 'Shibuya', 'note': 'Iconic scramble crossing and 360° open-air rooftop observation deck.'},
            {'name': 'Meiji Jingu Shrine', 'area': 'Harajuku', 'note': 'Peaceful forested Shinto shrine steps away from Takeshita Street.'},
            {'name': 'teamLab Planets', 'area': 'Toyosu', 'note': 'Immersive barefoot digital art museum.'}
        ],
        'hotels': [
            {'name': 'Nui. Hostel & Bar Lounge', 'tier': 'Budget', 'area': 'Kuramae', 'price': '$35–$55 / night'},
            {'name': 'Hotel Gracery Shinjuku', 'tier': 'Mid-Range', 'area': 'Shinjuku', 'price': '$130–$190 / night'},
            {'name': 'Park Hyatt Tokyo / Aman', 'tier': 'Luxury', 'area': 'Shinjuku / Otemachi', 'price': '$450+ / night'}
        ]
    },
    'Paris': {
        'country': 'France', 'currency': 'EUR (€)', 'language': 'French',
        'bestTime': 'Apr–Jun & Sep–Oct', 'dailyBudget': '$95–$200 / day',
        'emergency': '112 (EU Emergency)',
        'transport': 'Use the Metro with a Navigo Easy pass; most central districts are walkable.',
        'safetyTip': 'Watch for pickpockets near the Eiffel Tower, Louvre, and busy Metro lines.',
        'places': [
            {'name': 'Eiffel Tower & Trocadero', 'area': '7th Arr.', 'note': 'Best sunset & sparkling light views from Trocadero Gardens.'},
            {'name': 'Louvre Museum', 'area': '1st Arr.', 'note': 'Book timed-entry tickets ahead to see the Mona Lisa and Winged Victory.'},
            {'name': 'Montmartre & Sacre-Coeur', 'area': '18th Arr.', 'note': 'Hilltop artists\' quarter with panoramic views over Paris.'},
            {'name': 'Seine River Cruise', 'area': 'Central', 'note': 'Evening boat ride passing Notre-Dame and Musee d\'Orsay.'}
        ],
        'hotels': [
            {'name': 'Generator Paris', 'tier': 'Budget', 'area': 'Canal Saint-Martin', 'price': '$45–$75 / night'},
            {'name': 'Hotel Le Lapin Blanc', 'tier': 'Mid-Range', 'area': 'Latin Quarter', 'price': '$160–$230 / night'},
            {'name': 'Le Meurice', 'tier': 'Luxury', 'area': 'Tuileries', 'price': '$650+ / night'}
        ]
    },
    'Bali': {
        'country': 'Indonesia', 'currency': 'IDR (Rp)', 'language': 'Indonesian / Balinese',
        'bestTime': 'Apr–Oct (Dry Season)', 'dailyBudget': '$35–$95 / day',
        'emergency': '112 (Emergency) · 110 (Police)',
        'transport': 'Use Grab/Gojek for short rides or hire a private driver for day trips.',
        'safetyTip': 'Wear a helmet on scooters, drink bottled water, and respect temple dress codes.',
        'places': [
            {'name': 'Tegallalang Rice Terraces', 'area': 'Ubud', 'note': 'Lush emerald stepped rice paddies best visited early morning.'},
            {'name': 'Uluwatu Temple & Kecak Dance', 'area': 'Uluwatu', 'note': 'Clifftop sea temple with dramatic sunset ocean views.'},
            {'name': 'Nusa Penida (Kelingking)', 'area': 'Offshore', 'note': 'Fast boat day trip for turquoise coves and manta ray snorkeling.'},
            {'name': 'Sacred Monkey Forest', 'area': 'Ubud', 'note': 'Ancient jungle sanctuary home to hundreds of long-tailed macaques.'}
        ],
        'hotels': [
            {'name': 'Puri Garden Hotel & Hostel', 'tier': 'Budget', 'area': 'Ubud', 'price': '$20–$40 / night'},
            {'name': 'Alaya Resort Ubud', 'tier': 'Mid-Range', 'area': 'Ubud', 'price': '$95–$150 / night'},
            {'name': 'AYANA Resort Bali', 'tier': 'Luxury', 'area': 'Jimbaran', 'price': '$320+ / night'}
        ]
    },
    'London': {
        'country': 'United Kingdom', 'currency': 'GBP (£)', 'language': 'English',
        'bestTime': 'May–Sep', 'dailyBudget': '$100–$220 / day',
        'emergency': '999 / 112',
        'transport': 'Tap contactless card or Apple/Google Pay on the Tube & red buses.',
        'safetyTip': 'Most major museums (British Museum, Tate, Natural History) are free.',
        'places': [
            {'name': 'Tower of London & Tower Bridge', 'area': 'Tower Hill', 'note': 'Historic fortress housing the Crown Jewels.'},
            {'name': 'British Museum', 'area': 'Bloomsbury', 'note': 'World-renowned collection including the Rosetta Stone.'},
            {'name': 'Borough Market & South Bank', 'area': 'London Bridge', 'note': 'Artisan street food market and scenic Thames riverside walk.'},
            {'name': 'Buckingham Palace & Hyde Park', 'area': 'Westminster', 'note': 'Changing of the Guard and royal parkland.'}
        ],
        'hotels': [
            {'name': 'Wombat\'s City Hostel', 'tier': 'Budget', 'area': 'Tower Bridge', 'price': '$45–$75 / night'},
            {'name': 'The Hoxton, Shoreditch', 'tier': 'Mid-Range', 'area': 'Shoreditch', 'price': '$180–$260 / night'},
            {'name': 'The Savoy', 'tier': 'Luxury', 'area': 'Strand', 'price': '$600+ / night'}
        ]
    },
    'Dubai': {
        'country': 'UAE', 'currency': 'AED (د.إ)', 'language': 'Arabic / English',
        'bestTime': 'Nov–Mar (Pleasant Weather)', 'dailyBudget': '$90–$210 / day',
        'emergency': '999 (Police) · 998 (Ambulance)',
        'transport': 'Nol card covers Dubai Metro, trams, and buses; taxis are metered & reliable.',
        'safetyTip': 'Very safe city; dress modestly in old souks and mosques.',
        'places': [
            {'name': 'Burj Khalifa & Dubai Fountain', 'area': 'Downtown', 'note': 'World\'s tallest tower with choreographed evening fountain shows.'},
            {'name': 'Al Fahidi Historical District', 'area': 'Bur Dubai', 'note': 'Traditional wind-tower lanes, coffee museum, and Abra creek boats.'},
            {'name': 'Desert Safari & Dunes', 'area': 'Lahbab Desert', 'note': 'Sunset dune bashing, camel rides, and stargazing dinner.'},
            {'name': 'Museum of the Future', 'area': 'Sheikh Zayed Rd', 'note': 'Architectural landmark exploring space, climate, and AI.'}
        ],
        'hotels': [
            {'name': 'Rove Downtown', 'tier': 'Budget / Smart', 'area': 'Downtown', 'price': '$85–$130 / night'},
            {'name': 'Address Sky View', 'tier': 'Mid-Range / Upscale', 'area': 'Downtown', 'price': '$240–$360 / night'},
            {'name': 'Atlantis The Royal', 'tier': 'Luxury', 'area': 'Palm Jumeirah', 'price': '$650+ / night'}
        ]
    },
    'Mumbai': {
        'country': 'India', 'currency': 'INR (₹)', 'language': 'Hindi / Marathi / English',
        'bestTime': 'Nov–Feb', 'dailyBudget': '$30–$90 / day',
        'emergency': '112 (All-in-one Emergency)',
        'transport': 'Use Uber/Ola, metered black-and-yellow cabs, or the Aqua/Metro lines.',
        'safetyTip': 'Stick to bottled water and enjoy street food at busy, high-turnover stalls.',
        'places': [
            {'name': 'Gateway of India & Colaba', 'area': 'South Mumbai', 'note': 'Iconic seafront arch and heritage cafes like Leopold & Mondegar.'},
            {'name': 'Marine Drive', 'area': 'Churchgate', 'note': '3.6 km seaside promenade famous for sunset views.'},
            {'name': 'Elephanta Caves', 'area': 'Elephanta Island', 'note': 'UNESCO rock-cut temples reached by a 1-hour ferry from Gateway.'},
            {'name': 'Bandra Fort & Bandstand', 'area': 'Bandra West', 'note': 'Coastal sea-link views and vibrant cafe culture.'}
        ],
        'hotels': [
            {'name': 'Backpacker Panda Colaba', 'tier': 'Budget', 'area': 'Colaba', 'price': '$18–$35 / night'},
            {'name': 'Fariyas Hotel Mumbai', 'tier': 'Mid-Range', 'area': 'Colaba', 'price': '$90–$140 / night'},
            {'name': 'The Taj Mahal Palace', 'tier': 'Luxury', 'area': 'Apollo Bunder', 'price': '$320+ / night'}
        ]
    },
    'Singapore': {
        'country': 'Singapore', 'currency': 'SGD (S$)', 'language': 'English / Malay / Mandarin / Tamil',
        'bestTime': 'Feb–Apr & Jul–Sep', 'dailyBudget': '$85–$180 / day',
        'emergency': '999 (Police) · 995 (Ambulance)',
        'transport': 'Contactless card or EZ-Link on MRT trains reaches almost every attraction.',
        'safetyTip': 'Eat at hawker centres (Maxwell, Lau Pa Sat) for world-class $4–$6 meals.',
        'places': [
            {'name': 'Gardens by the Bay', 'area': 'Marina Bay', 'note': 'Supertree Grove light show, Cloud Forest waterfall, and Flower Dome.'},
            {'name': 'Jewel Changi Airport', 'area': 'Changi', 'note': 'World\'s tallest indoor waterfall surrounded by a lush forest canopy.'},
            {'name': 'Chinatown & Kampong Glam', 'area': 'Central', 'note': 'Vibrant heritage shophouses, temples, and Haji Lane murals.'},
            {'name': 'Sentosa Island', 'area': 'South Coast', 'note': 'Beaches, cable car views, and Universal Studios.'}
        ],
        'hotels': [
            {'name': 'The Pod Boutique Capsule', 'tier': 'Budget', 'area': 'Kampong Glam', 'price': '$45–$75 / night'},
            {'name': 'Village Hotel Bugis', 'tier': 'Mid-Range', 'area': 'Bugis', 'price': '$150–$210 / night'},
            {'name': 'Marina Bay Sands', 'tier': 'Luxury', 'area': 'Marina Bay', 'price': '$550+ / night'}
        ]
    },
    'Bangkok': {
        'country': 'Thailand', 'currency': 'THB (฿)', 'language': 'Thai',
        'bestTime': 'Nov–Feb (Cool & Dry)', 'dailyBudget': '$35–$85 / day',
        'emergency': '191 (Police) · 1155 (Tourist Police)',
        'transport': 'BTS Skytrain, MRT, and Chao Phraya river boats beat heavy road traffic.',
        'safetyTip': 'Use Grab or insist on the taxi meter; avoid unsolicited tuk-tuk tour offers.',
        'places': [
            {'name': 'The Grand Palace & Wat Pho', 'area': 'Old City', 'note': 'Dazzling royal complex and the giant Reclining Buddha.'},
            {'name': 'Wat Arun (Temple of Dawn)', 'area': 'Chao Phraya', 'note': 'Riverside porcelain-tiled spire glowing at sunset.'},
            {'name': 'Chatuchak Weekend Market', 'area': 'Mo Chit', 'note': 'Massive open-air market with 15,000+ stalls.'},
            {'name': 'Yaowarat (Chinatown)', 'area': 'Samphanthawong', 'note': 'Neon-lit street food paradise after dark.'}
        ],
        'hotels': [
            {'name': 'Once Again Hostel', 'tier': 'Budget', 'area': 'Old City', 'price': '$18–$35 / night'},
            {'name': 'Novotel Bangkok Sukhumvit', 'tier': 'Mid-Range', 'area': 'Sukhumvit', 'price': '$85–$130 / night'},
            {'name': 'Mandarin Oriental Bangkok', 'tier': 'Luxury', 'area': 'Riverside', 'price': '$450+ / night'}
        ]
    },
    'Seoul': {
        'country': 'South Korea', 'currency': 'KRW (₩)', 'language': 'Korean',
        'bestTime': 'Apr–Jun & Sep–Nov', 'dailyBudget': '$65–$140 / day',
        'emergency': '112 (Police) · 119 (Ambulance)',
        'transport': 'Buy a T-money card and use Naver Map / KakaoMap for accurate walking & subway routes.',
        'safetyTip': 'Very safe 24/7; convenience stores (CU/GS25) are great for quick snacks and T-money top-ups.',
        'places': [
            {'name': 'Gyeongbokgung Palace', 'area': 'Jongno', 'note': 'Grand Joseon royal palace; free entry if wearing a Hanbok.'},
            {'name': 'Bukchon Hanok Village', 'area': 'Jongno', 'note': 'Preserved traditional wooden courtyard homes.'},
            {'name': 'N Seoul Tower', 'area': 'Namsan', 'note': 'Cable car ride and skyline views across Seoul.'},
            {'name': 'Hongdae & Myeongdong', 'area': 'West / Central', 'note': 'Indie street performances, K-beauty shops, and night food stalls.'}
        ],
        'hotels': [
            {'name': 'Zzzip Guesthouse', 'tier': 'Budget', 'area': 'Hongdae', 'price': '$30–$55 / night'},
            {'name': 'L7 Myeongdong', 'tier': 'Mid-Range', 'area': 'Myeongdong', 'price': '$120–$175 / night'},
            {'name': 'Signiel Seoul', 'tier': 'Luxury', 'area': 'Jamsil', 'price': '$400+ / night'}
        ]
    },
    'Sydney': {
        'country': 'Australia', 'currency': 'AUD (A$)', 'language': 'English',
        'bestTime': 'Sep–Nov & Mar–May', 'dailyBudget': '$95–$195 / day',
        'emergency': '000 (Emergency)',
        'transport': 'Tap contactless card on Sydney ferries, trains, and light rail (Opal caps daily fares).',
        'safetyTip': 'Always swim between the red-and-yellow flags at Bondi and Manly beaches.',
        'places': [
            {'name': 'Sydney Opera House & Circular Quay', 'area': 'Harbour', 'note': 'Iconic sail-shaped performing arts centre on the harbour.'},
            {'name': 'Bondi to Coogee Coastal Walk', 'area': 'Eastern Suburbs', 'note': '6 km cliffside path with ocean pools and beaches.'},
            {'name': 'Sydney Harbour Bridge', 'area': 'The Rocks', 'note': 'Walk across for free or book a BridgeClimb.'},
            {'name': 'Manly Ferry', 'area': 'Manly', 'note': '30-minute scenic harbour crossing to Manly Beach.'}
        ],
        'hotels': [
            {'name': 'Wake Up! Sydney Central', 'tier': 'Budget', 'area': 'Haymarket', 'price': '$40–$70 / night'},
            {'name': 'Rydges Sydney Harbour', 'tier': 'Mid-Range', 'area': 'The Rocks', 'price': '$170–$240 / night'},
            {'name': 'Park Hyatt Sydney', 'tier': 'Luxury', 'area': 'The Rocks', 'price': '$650+ / night'}
        ]
    },
    'Rome': {
        'country': 'Italy', 'currency': 'EUR (€)', 'language': 'Italian',
        'bestTime': 'Apr–Jun & Sep–Oct', 'dailyBudget': '$85–$175 / day',
        'emergency': '112 (EU Emergency)',
        'transport': 'Historic centre is best explored on foot; Metro A/B connect Termini to Vatican & Colosseum.',
        'safetyTip': 'Book Colosseum & Vatican Museums weeks ahead; refill water at public "nasoni" fountains.',
        'places': [
            {'name': 'Colosseum & Roman Forum', 'area': 'Centro Storico', 'note': 'Ancient gladiator arena and heart of the Roman Empire.'},
            {'name': 'Vatican Museums & St. Peter\'s', 'area': 'Vatican City', 'note': 'Sistine Chapel ceiling and St. Peter\'s Basilica dome.'},
            {'name': 'Trevi Fountain & Pantheon', 'area': 'Trevi', 'note': 'Visit Trevi at sunrise to avoid dense midday crowds.'},
            {'name': 'Trastevere', 'area': 'West Bank', 'note': 'Cobblestone alleys packed with trattorias and gelato.'}
        ],
        'hotels': [
            {'name': 'The RomeHello Hostel', 'tier': 'Budget', 'area': 'Repubblica', 'price': '$40–$70 / night'},
            {'name': 'Hotel Artemide', 'tier': 'Mid-Range', 'area': 'Via Nazionale', 'price': '$175–$250 / night'},
            {'name': 'Hotel Hassler Roma', 'tier': 'Luxury', 'area': 'Spanish Steps', 'price': '$600+ / night'}
        ]
    },
    'Amsterdam': {
        'country': 'Netherlands', 'currency': 'EUR (€)', 'language': 'Dutch / English',
        'bestTime': 'Apr–May (Tulips) & Jun–Sep', 'dailyBudget': '$95–$190 / day',
        'emergency': '112 (Emergency)',
        'transport': 'Trams, canal ferries (free behind Centraal), and rented bikes.',
        'safetyTip': 'Watch carefully for cyclists when crossing bike lanes; book Anne Frank House online.',
        'places': [
            {'name': 'Rijksmuseum & Van Gogh Museum', 'area': 'Museumplein', 'note': 'Dutch Golden Age masterpieces and Van Gogh\'s Sunflowers.'},
            {'name': 'Jordaan Canal Ring', 'area': 'Jordaan', 'note': 'UNESCO 17th-century canals, boutiques, and brown cafes.'},
            {'name': 'Anne Frank House', 'area': 'Prinsengracht', 'note': 'Moving historic canal-side museum (advance tickets only).'},
            {'name': 'A\'DAM Lookout', 'area': 'Amsterdam Noord', 'note': 'Free ferry across the IJ river for panoramic rooftop views.'}
        ],
        'hotels': [
            {'name': 'ClinkNOORD Hostel', 'tier': 'Budget', 'area': 'Noord', 'price': '$40–$70 / night'},
            {'name': 'Hotel Estheréa', 'tier': 'Mid-Range', 'area': 'Singel Canal', 'price': '$180–$260 / night'},
            {'name': 'Pulitzer Amsterdam', 'tier': 'Luxury', 'area': 'Prinsengracht', 'price': '$420+ / night'}
        ]
    },
    'NYC': {
        'country': 'USA', 'currency': 'USD ($)', 'language': 'English',
        'bestTime': 'Apr–Jun & Sep–Nov', 'dailyBudget': '$120–$260 / day',
        'emergency': '911',
        'transport': 'Tap contactless card (OMNY) on the 24/7 NYC Subway.',
        'safetyTip': 'Walk across Brooklyn Bridge early morning; Staten Island Ferry is free with Statue of Liberty views.',
        'places': [
            {'name': 'Central Park & The Met', 'area': 'Manhattan', 'note': '843-acre green oasis beside the Metropolitan Museum of Art.'},
            {'name': 'Top of the Rock / Edge', 'area': 'Midtown / Hudson Yards', 'note': 'Skyline views of the Empire State Building.'},
            {'name': 'Brooklyn Bridge & DUMBO', 'area': 'Lower Manhattan / Brooklyn', 'note': 'Iconic bridge walk and waterfront skyline park.'},
            {'name': 'High Line & Chelsea Market', 'area': 'Chelsea', 'note': 'Elevated rail-track park and indoor food hall.'}
        ],
        'hotels': [
            {'name': 'HI New York City Hostel', 'tier': 'Budget', 'area': 'Upper West Side', 'price': '$55–$90 / night'},
            {'name': 'Arlo Midtown', 'tier': 'Mid-Range', 'area': 'Midtown', 'price': '$200–$300 / night'},
            {'name': 'The Plaza / 1 Hotel Brooklyn', 'tier': 'Luxury', 'area': 'Central Park / DUMBO', 'price': '$550+ / night'}
        ]
    },
    'Cairo': {
        'country': 'Egypt', 'currency': 'EGP (E£)', 'language': 'Arabic',
        'bestTime': 'Oct–Apr', 'dailyBudget': '$35–$85 / day',
        'emergency': '122 (Police) · 126 (Tourist Police)',
        'transport': 'Use Uber or Careem for transparent, air-conditioned rides.',
        'safetyTip': 'Negotiate souvenir prices at Khan el-Khalili and hire licensed guides at Giza.',
        'places': [
            {'name': 'Pyramids of Giza & Great Sphinx', 'area': 'Giza Plateau', 'note': 'Last surviving Wonder of the Ancient World—arrive at 8 AM.'},
            {'name': 'Grand Egyptian Museum', 'area': 'Giza', 'note': 'Monumental new museum showcasing Tutankhamun\'s treasures.'},
            {'name': 'Khan el-Khalili Bazaar', 'area': 'Islamic Cairo', 'note': 'Historic spice, lantern, and craft market.'},
            {'name': 'Nile Felucca Sail', 'area': 'Zamalek / Corniche', 'note': 'Traditional wooden sailboat ride at sunset.'}
        ],
        'hotels': [
            {'name': 'Holy Sheet Hostel', 'tier': 'Budget', 'area': 'Downtown', 'price': '$15–$30 / night'},
            {'name': 'Steigenberger Hotel El Tahrir', 'tier': 'Mid-Range', 'area': 'Tahrir Square', 'price': '$95–$145 / night'},
            {'name': 'Marriott Mena House', 'tier': 'Luxury', 'area': 'Giza (Pyramid View)', 'price': '$300+ / night'}
        ]
    },
    'Beijing': {
        'country': 'China', 'currency': 'CNY (¥)', 'language': 'Mandarin',
        'bestTime': 'Apr–May & Sep–Oct', 'dailyBudget': '$55–$125 / day',
        'emergency': '110 (Police) · 120 (Ambulance)',
        'transport': 'Link your card in Alipay/WeChat Pay for subway QR codes and digital payments.',
        'safetyTip': 'Reserve Forbidden City & Great Wall tickets ahead using your passport number.',
        'places': [
            {'name': 'Great Wall (Mutianyu)', 'area': 'Huairou', 'note': 'Scenic, less-crowded restored section with cable car & toboggan.'},
            {'name': 'Forbidden City', 'area': 'Dongcheng', 'note': 'Imperial palace complex of the Ming and Qing dynasties.'},
            {'name': 'Temple of Heaven', 'area': 'Dongcheng', 'note': 'Iconic circular prayer hall surrounded by morning tai-chi parks.'},
            {'name': 'Summer Palace', 'area': 'Haidian', 'note': 'Lakeside gardens, marble boat, and hilltop pagodas.'}
        ],
        'hotels': [
            {'name': 'Peking Yard Hostel', 'tier': 'Budget', 'area': 'Hutong District', 'price': '$25–$45 / night'},
            {'name': 'Novotel Beijing Peace', 'tier': 'Mid-Range', 'area': 'Wangfujing', 'price': '$95–$145 / night'},
            {'name': 'The Peninsula Beijing', 'tier': 'Luxury', 'area': 'Wangfujing', 'price': '$350+ / night'}
        ]
    },
    'Toronto': {
        'country': 'Canada', 'currency': 'CAD (C$)', 'language': 'English / French',
        'bestTime': 'May–Oct', 'dailyBudget': '$90–$180 / day',
        'emergency': '911',
        'transport': 'Tap contactless card on TTC subways, streetcars, and buses.',
        'safetyTip': 'Walk the Toronto Islands ferry route for the best skyline photos.',
        'places': [
            {'name': 'CN Tower & Ripley\'s Aquarium', 'area': 'Entertainment District', 'note': 'Glass-floor observation deck and underwater tunnel.'},
            {'name': 'Distillery Historic District', 'area': 'East Downtown', 'note': 'Pedestrian Victorian brick lanes with cafes and galleries.'},
            {'name': 'St. Lawrence Market', 'area': 'Old Town', 'note': 'Historic food market famous for peameal bacon sandwiches.'},
            {'name': 'Toronto Islands', 'area': 'Lake Ontario', 'note': '15-minute ferry to car-free beaches and bike trails.'}
        ],
        'hotels': [
            {'name': 'Samesun Toronto', 'tier': 'Budget', 'area': 'Kensington Market', 'price': '$45–$75 / night'},
            {'name': 'Chelsea Hotel Toronto', 'tier': 'Mid-Range', 'area': 'Downtown', 'price': '$160–$230 / night'},
            {'name': 'Fairmont Royal York', 'tier': 'Luxury', 'area': 'Union Station', 'price': '$350+ / night'}
        ]
    }
}


@App.route('/api/city-guide/<city>', methods=['GET'])
def get_city_guide(city):
    clean = (city or '').split(',')[0].strip()
    matched_key = next((k for k in CITY_GUIDES if k.lower() == clean.lower()), None)
    if matched_key:
        return jsonify({'city': matched_key, **CITY_GUIDES[matched_key]})
    return jsonify({
        'city': clean or 'Destination',
        'country': 'Global Destination',
        'currency': 'Local Currency',
        'language': 'Local & English',
        'bestTime': 'Spring & Autumn',
        'dailyBudget': '$50–$130 / day',
        'emergency': '112 / 911',
        'transport': 'Use local transit apps or verified rideshare options from the airport.',
        'safetyTip': 'Meet travel buddies in public places first and share your itinerary with family.',
        'places': [
            {'name': f'{clean} Historic Old Town', 'area': 'Central', 'note': 'Explore local architecture, markets, and cultural landmarks.'},
            {'name': f'{clean} Main Waterfront / Park', 'area': 'Scenic Zone', 'note': 'Great spot for sunset walks and meeting fellow travelers.'},
            {'name': f'{clean} Local Food Market', 'area': 'Downtown', 'note': 'Sample authentic regional dishes and street snacks.'}
        ],
        'hotels': [
            {'name': f'{clean} Central Backpackers', 'tier': 'Budget', 'area': 'City Centre', 'price': '$25–$45 / night'},
            {'name': f'{clean} Boutique Inn', 'tier': 'Mid-Range', 'area': 'Downtown', 'price': '$90–$150 / night'},
            {'name': f'{clean} Grand Palace Hotel', 'tier': 'Luxury', 'area': 'Prime District', 'price': '$260+ / night'}
        ]
    })


@App.route('/api/graph/edge', methods=['POST'])
def add_edge():
    data  = request.get_json() or {}
    city1 = data.get('city1', '').strip()
    city2 = data.get('city2', '').strip()
    if not city1 or not city2:
        return jsonify({'error': 'city1 and city2 are required.'}), 400
    location_graph.add_edge(city1, city2)
    # Persist new edge
    conn = get_db()
    conn.execute("INSERT OR IGNORE INTO graph_edges(city1,city2) VALUES (?,?)", (city1, city2))
    conn.commit()
    conn.close()
    broadcast('new_route', {'city1': city1, 'city2': city2, 'stats': current_stats()})
    return jsonify({'message': f'Route added: {city1} ↔ {city2}'})



@App.route('/api/requests', methods=['POST'])
def send_request():
    global match_count
    data = request.get_json() or {}

    from_user   = data.get('from', '').strip()
    to_user     = data.get('to', '').strip()
    destination = data.get('destination', '').strip()

    if not from_user or not to_user or not destination:
        return jsonify({'error': 'from, to and destination are required.'}), 400
    if from_user.lower() == 'guest traveler':
        return jsonify({'error': 'Please log in to send a connection request.'}), 401

    req = {
        'id':          int(datetime.now().timestamp() * 1000),
        'from':        from_user,
        'to':          to_user,
        'destination': destination,
        'status':      'pending',
        'created_at':  datetime.now().isoformat()
    }

   
    request_queue.enqueue(req)

    
    undo_stack.push(req)

    
    conn = get_db()
    conn.execute('''
        INSERT INTO requests (id, from_user, to_user, destination, status, created_at)
        VALUES (?,?,?,?,?,?)
    ''', (req['id'], req['from'], req['to'], req['destination'], req['status'], req['created_at']))
    conn.commit()
    conn.close()

    broadcast('new_request', {'request': req, 'queueSize': request_queue.get_size(), 'stats': current_stats()})

    return jsonify({
        'message':   f'Request queued! Queue size: {request_queue.get_size()}',
        'request':   req,
        'queueSize': request_queue.get_size()
    }), 201


@App.route('/api/requests', methods=['GET'])
def get_requests():
    return jsonify({
        'queue': request_queue.to_list(),
        'size':  request_queue.get_size()
    })



@App.route('/api/requests/process', methods=['POST'])
def process_request():
    global match_count
    if request_queue.is_empty():
        return jsonify({'error': 'Queue is empty — nothing to process.'}), 400

    # ─ Queue: dequeue ─
    processed = request_queue.dequeue()
    undo_stack.data = [r for r in undo_stack.data if r.get('id') != processed.get('id')]
    match_count += 1

    
    conn = get_db()
    conn.execute("UPDATE requests SET status='processed' WHERE id=?", (processed.get('id'),))
    conn.execute('''
        INSERT INTO matches (from_user, to_user, destination, matched_at)
        VALUES (?,?,?,?)
    ''', (processed.get('from'), processed.get('to'), processed.get('destination'), datetime.now().isoformat()))
    conn.commit()
    conn.close()

    broadcast('match_made', {'processed': processed, 'totalMatches': match_count, 'stats': current_stats()})

    return jsonify({
        'message':     f"Matched: {processed.get('from')} ↔ {processed.get('to')} for {processed.get('destination')}",
        'processed':   processed,
        'totalMatches': match_count
    })


@App.route('/api/requests/undo', methods=['POST'])
def undo_request():
    if undo_stack.is_empty():
        return jsonify({'error': 'Stack is empty — no requests to undo.'}), 400

    # ─ Stack: pop ─
    undone = undo_stack.pop()

    # Remove from Queue if still pending
    request_queue.data = [r for r in request_queue.data if r.get('id') != undone.get('id')]

    # ─ SQLite: mark undone + log ─
    conn = get_db()
    conn.execute("UPDATE requests SET status='undone' WHERE id=?", (undone.get('id'),))
    conn.execute('''
        INSERT INTO undo_log (request_id, from_user, to_user, destination, undone_at)
        VALUES (?,?,?,?,?)
    ''', (undone.get('id'), undone.get('from'), undone.get('to'), undone.get('destination'), datetime.now().isoformat()))
    conn.commit()
    conn.close()

    broadcast('request_undone', {'undone': undone, 'stats': current_stats()})

    return jsonify({
        'message': f"Undone: {undone.get('from')} → {undone.get('to')} ({undone.get('destination')})",
        'undone':  undone,
        'stackSize': undo_stack.size()
    })


@App.route('/api/requests/<int:req_id>/approve', methods=['POST'])
def approve_request_by_id(req_id):
    global match_count
    target = next((r for r in request_queue.data if r.get('id') == req_id), None)
    if not target:
        return jsonify({'error': 'Pending request not found.'}), 404

    request_queue.data = [r for r in request_queue.data if r.get('id') != req_id]
    undo_stack.data = [r for r in undo_stack.data if r.get('id') != req_id]
    match_count += 1

    conn = get_db()
    conn.execute("UPDATE requests SET status='processed' WHERE id=?", (req_id,))
    conn.execute('''
        INSERT INTO matches (from_user, to_user, destination, matched_at)
        VALUES (?,?,?,?)
    ''', (target.get('from'), target.get('to'), target.get('destination'), datetime.now().isoformat()))
    conn.commit()
    conn.close()

    broadcast('match_made', {'processed': target, 'totalMatches': match_count, 'stats': current_stats()})
    return jsonify({
        'message': f"Matched: {target.get('from')} ↔ {target.get('to')} for {target.get('destination')}",
        'processed': target,
        'totalMatches': match_count
    })


@App.route('/api/requests/<int:req_id>/decline', methods=['POST'])
def decline_request_by_id(req_id):
    target = next((r for r in request_queue.data if r.get('id') == req_id), None)
    if not target:
        return jsonify({'error': 'Pending request not found.'}), 404

    request_queue.data = [r for r in request_queue.data if r.get('id') != req_id]
    undo_stack.data = [r for r in undo_stack.data if r.get('id') != req_id]

    conn = get_db()
    conn.execute("UPDATE requests SET status='declined' WHERE id=?", (req_id,))
    conn.commit()
    conn.close()

    broadcast('request_declined', {'declined': target, 'stats': current_stats()})
    return jsonify({
        'message': f"Declined request from {target.get('from')} for {target.get('destination')}",
        'declined': target
    })


@App.route('/api/history', methods=['GET'])
def get_history():
    conn = get_db()
    matches = [dict(r) for r in conn.execute("SELECT * FROM matches ORDER BY id DESC LIMIT 20")]
    undone = [dict(r) for r in conn.execute("SELECT * FROM undo_log ORDER BY id DESC LIMIT 20")]
    conn.close()
    return jsonify({'matches': matches, 'undoLog': undone})


@App.route('/api/messages', methods=['GET'])
def get_messages():
    u1 = request.args.get('user1', '').strip()
    u2 = request.args.get('user2', '').strip()
    if not u1 or not u2:
        return jsonify([])
    conn = get_db()
    rows = conn.execute('''
        SELECT * FROM messages
        WHERE (sender=? AND recipient=?) OR (sender=? AND recipient=?)
        ORDER BY id ASC LIMIT 100
    ''', (u1, u2, u2, u1)).fetchall()
    conn.close()
    return jsonify([dict(r) for r in rows])


@App.route('/api/messages', methods=['POST'])
def send_message():
    data = request.get_json() or {}
    sender = data.get('sender', '').strip()
    recipient = data.get('recipient', '').strip()
    body = data.get('body', '').strip()
    if not sender or not recipient or not body:
        return jsonify({'error': 'sender, recipient, and body are required.'}), 400
    created_at = datetime.now().isoformat()
    conn = get_db()
    cur = conn.execute(
        'INSERT INTO messages (sender, recipient, body, created_at) VALUES (?,?,?,?)',
        (sender, recipient, body, created_at)
    )
    msg_id = cur.lastrowid
    conn.commit()
    conn.close()
    msg = {'id': msg_id, 'sender': sender, 'recipient': recipient, 'body': body, 'created_at': created_at}
    broadcast('new_message', msg)
    return jsonify(msg), 201


@App.route('/api/stats', methods=['GET'])
def get_stats():
    return jsonify({
        'users':     len(array_users),
        'queue':     request_queue.get_size(),
        'matches':   match_count,
        'undoStack': undo_stack.size(),
        'graphNodes': len(location_graph.get_all())
    })


@App.route('/api/stream', methods=['GET'])
def stream():
    """Server-Sent Events endpoint. Each connected client gets its own
    Queue subscribed to broadcast(); events are pushed the moment a
    registration/request/match/route happens elsewhere in the app."""
    client_q = queue.Queue(maxsize=100)
    with _subscribers_lock:
        _subscribers.append(client_q)

    def event_stream():
        try:
            # Send an initial snapshot so the UI has numbers immediately
            yield f"data: {json.dumps({'type': 'snapshot', 'data': {'stats': current_stats()}})}\n\n"
            while True:
                try:
                    payload = client_q.get(timeout=15)
                    yield f"data: {payload}\n\n"
                except queue.Empty:
                    yield ": keep-alive\n\n"
        except GeneratorExit:
            pass
        finally:
            with _subscribers_lock:
                if client_q in _subscribers:
                    _subscribers.remove(client_q)

    return Response(stream_with_context(event_stream()), mimetype='text/event-stream',
                     headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})


@App.route('/api/reports', methods=['POST'])
def submit_report():
    data     = request.get_json() or {}
    reporter = data.get('reporter', 'Anonymous').strip()
    reported = data.get('reported', '').strip()
    reason   = data.get('reason', '').strip()

    if not reported or not reason:
        return jsonify({'error': 'Reported user name and reason are required.'}), 400

    conn = get_db()
    conn.execute('''
        INSERT INTO reports (reporter, reported, reason, created_at)
        VALUES (?,?,?,?)
    ''', (reporter, reported, reason, datetime.now().isoformat()))
    conn.commit()
    conn.close()

    return jsonify({'message': f'Report submitted for "{reported}". Our team will review within 24 hours.'}), 201



_otp_store = {}   # { email_or_phone : {'otp': str, 'expires_at': float} }

@App.route('/api/otp/send', methods=['POST'])
def send_otp():
    data    = request.get_json() or {}
    channel = data.get('channel', '')     # 'email' or 'mobile'
    target  = data.get('target', '').strip()

    if not target:
        return jsonify({'error': 'Email or phone is required.'}), 400

    otp = str(random.randint(100000, 999999))
    _otp_store[target] = {'otp': otp, 'expires_at': time.time() + 120}

    # In a real app you would send via SMTP / SMS gateway here.
    # For demo we return the OTP directly so the frontend can show it.
    return jsonify({
        'message': f'OTP sent to {target}',
        'otp':     otp      # Remove this line in production!
    })


@App.route('/api/otp/verify', methods=['POST'])
def verify_otp():
    data    = request.get_json() or {}
    target  = data.get('target', '').strip()
    entered = data.get('otp', '').strip()

    entry = _otp_store.get(target)
    if not entry:
        return jsonify({'error': 'No OTP found. Please request a new one.'}), 400

    if time.time() > entry['expires_at']:
        del _otp_store[target]
        return jsonify({'error': 'OTP expired. Please request a new one.', 'verified': False}), 400

    if entered == entry['otp']:
        del _otp_store[target]    # Consume OTP — one-time use
        return jsonify({'message': 'OTP verified successfully.', 'verified': True})
    else:
        return jsonify({'error': 'Incorrect OTP. Try again.', 'verified': False}), 400


_bootstrapped = False


def bootstrap_app():
    global _bootstrapped
    if _bootstrapped:
        return
    init_db()
    seed_if_empty()
    load_db_into_memory()
    _bootstrapped = True


bootstrap_app()


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    print(f"Travel Buddy Finder running on http://localhost:{port}")
    App.run(debug=False, host='0.0.0.0', port=port, threaded=True)
