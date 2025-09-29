from prefect.variables import Variable

# answer is a variable set in the UI or code
var = Variable.get("football_victories")  
print(var)