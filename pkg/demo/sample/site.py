import json


def load(path="menu.json"):
    with open(path) as f:
        return json.load(f)


def page(menu):
    rows = [f"{item['name']}: {item['price'] / 100:.2f}" for item in menu if "price" in item]
    return "\n".join(rows)


if __name__ == "__main__":
    print(page(load()))
