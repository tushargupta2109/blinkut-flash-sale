package catalog

// The 20 hot products of the sale. Any other product shows its id as its name.
var names = map[string]string{
	"p1": "Milk 1 L", "p2": "Bread", "p3": "Eggs, pack of 12", "p4": "Paneer 200 g",
	"p5": "Butter 500 g", "p6": "Basmati rice 5 kg", "p7": "Sunflower oil 1 L", "p8": "Sugar 1 kg",
	"p9": "Tea 500 g", "p10": "Coffee 200 g", "p11": "Kaju katli 500 g", "p12": "Gulab jamun 1 kg",
	"p13": "Mixed dry fruits 500 g", "p14": "Chocolate gift box", "p15": "Diyas, pack of 12",
	"p16": "LED string lights", "p17": "Rangoli colours", "p18": "Incense sticks",
	"p19": "Cola 2 L", "p20": "Potato chips, party pack",
}

func productName(id string) string {
	if n, ok := names[id]; ok {
		return n
	}
	return id
}
